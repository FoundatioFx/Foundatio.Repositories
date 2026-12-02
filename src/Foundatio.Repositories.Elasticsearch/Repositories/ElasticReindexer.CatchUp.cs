using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.Core.Search;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Utility;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch;

public partial class ElasticReindexer
{
    private const string ID_FIELD = "id";

    /// <summary>Plans non-blocking catch-up and captures every primary checkpoint when changes may be unreachable.</summary>
    /// <remarks>
    /// Quiesced copies always rescan the whole source. An empty non-quiesced source still needs a checkpoint
    /// guard; one sampled ObjectId only selects a strategy and does not prove that all changed IDs are reachable.
    /// </remarks>
    private async Task<CatchUpPlan> PlanCatchUpAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        // Elasticsearch rejects a reindex whose source and destination are the same index, so this never
        // reaches the guard - the copy fails first. Exempting it keeps the guard from reading a sequence
        // number it cannot use and from ever masking that validation error with a misleading refusal.
        if (workItem.OldIndex == workItem.NewIndex)
            return new CatchUpPlan(CanCatchUp: !String.IsNullOrEmpty(workItem.TimestampField), InPlace: true);

        if (workItem.QuiesceSource || !String.IsNullOrEmpty(workItem.TimestampField))
            return new CatchUpPlan(CanCatchUp: true);

        // The sample below is a search, so it only sees refreshed writes. Without this, a source loaded with
        // refresh disabled looks empty, which would disable both the catch-up pass and the change guard while
        // the copy - which refreshes first - copied a full index.
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();

        var sampleResult = await GetSampleDocumentIdAsync(workItem.OldIndex, cancellationToken).AnyContext();

        switch (sampleResult.Status)
        {
            case SampleIdStatus.Empty:
                _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Source index is empty, skipping second pass.", workItem.OldIndex, workItem.NewIndex);
                var emptyCheckpoint = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
                return new CatchUpPlan(CanCatchUp: false, SourceIsEmpty: true, StartingCheckpoint: emptyCheckpoint, SequenceNumberReadable: emptyCheckpoint is not null);

            case SampleIdStatus.Found when ObjectId.TryParse(sampleResult.Id!, out _):
                // A baseline is recorded here too, even though this branch *can* catch up. The ObjectId catch-up
                // ranges on the id, which encodes only *creation* time, so it finds documents created during the
                // copy but is blind to an in-place update of an older document, and to a delete. The baseline is
                // what lets the guard tell those apart afterwards.
                ReindexSourceCheckpoint? objectIdMaxSeqNo = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
                _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Using ObjectId-based second pass (no TimestampField).", workItem.OldIndex, workItem.NewIndex);
                return new CatchUpPlan(CanCatchUp: true, StartingCheckpoint: objectIdMaxSeqNo, SequenceNumberReadable: objectIdMaxSeqNo is not null, CatchUpIsCreationTimeOnly: true);

            case SampleIdStatus.Found:
                // The one case that genuinely cannot catch up. Record the source's sequence number so the
                // enforcement below can tell a static source (safe) from one being written to (not safe).
                ReindexSourceCheckpoint? maxSeqNo = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
                _logger.LogInformation(
                    "Reindex {OldIndex} -> {NewIndex}: No TimestampField and IDs are not ObjectIds (sample: {SampleId}), so documents written during the copy cannot be caught up. The copy will only be promoted if the source does not change while it runs.",
                    workItem.OldIndex, workItem.NewIndex, sampleResult.Id);
                return new CatchUpPlan(CanCatchUp: false, StartingCheckpoint: maxSeqNo, SequenceNumberReadable: maxSeqNo is not null);

            default:
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    "source ID classification failed; refusing to assume that timestamp-free catch-up is safe");
        }
    }

    /// <summary>
    /// Refuses to promote a destination when the source changed during a copy that has no way to catch up.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called before the aliases are switched, so refusing leaves the alias on the source and the source intact.
    /// The condition is that this migration cannot perform its required catch-up <em>and</em> the source
    /// actually changed — not merely that the documents use custom ids. A static source needs no catch-up, so
    /// that case is unaffected.
    /// </para>
    /// <para>
    /// Change is detected by the complete per-primary checkpoint vector, which advances on inserts, updates, and
    /// deletes alike. Document counts cannot do this: an update leaves the count unchanged, and an insert can
    /// offset a delete.
    /// </para>
    /// <para>
    /// Fails closed when the sequence number could not be read, because "no evidence of change" is not evidence
    /// of no change — the mistake this whole class of bug is made of.
    /// </para>
    /// </remarks>
    /// <exception cref="ReindexIncompleteException">
    /// The source changed during the copy and those changes cannot be found again.
    /// </exception>
    private async Task<ReindexSourceCheckpoint?> EnsureCatchUpPossibleAsync(ReindexWorkItem workItem, CatchUpPlan plan, DateTime startTime, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        if (plan.InPlace)
            return null;

        if (plan.CatchUpIsCreationTimeOnly)
            return await EnsureNoUncatchableChangesAsync(workItem, plan, startTime, progressCallbackAsync, cancellationToken).AnyContext();

        if (plan.CanCatchUp)
            return null;

        if (!plan.SequenceNumberReadable)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                $"{workItem.OldIndex} has no timestamp field and its document ids are not ObjectIds, so documents written during the copy cannot be caught up - and whether any were written could not be determined because the source's sequence numbers could not be read. Refusing to promote {workItem.NewIndex}. Add IHaveDates to the model, use ObjectId-format ids, or stop writes to {workItem.OldIndex} for the duration of the migration.");

        ReindexSourceCheckpoint? currentMaxSeqNo = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
        if (currentMaxSeqNo is null)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                $"{workItem.OldIndex} has no timestamp field and its document ids are not ObjectIds, so documents written during the copy cannot be caught up - and whether any were written could not be confirmed because the source's sequence numbers could not be re-read. Refusing to promote {workItem.NewIndex}.");

        if (!currentMaxSeqNo.Matches(plan.StartingCheckpoint!))
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                $"{workItem.OldIndex} was written to during the copy (primary shard checkpoints changed), and because it has no timestamp field and its document ids are not ObjectIds those changes cannot be caught up. Refusing to promote {workItem.NewIndex}; {workItem.OldIndex} is unchanged and still serving the alias. Add IHaveDates to the model, use ObjectId-format ids, or stop writes for the duration of the migration.");

        _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Source primary shard checkpoints did not change during the copy; no catch-up is required.",
            workItem.OldIndex, workItem.NewIndex);
        return currentMaxSeqNo;
    }

    /// <summary>Examines every changed document on each primary's own sequence-number range.</summary>
    private async Task<ReindexSourceCheckpoint> EnsureNoUncatchableChangesAsync(ReindexWorkItem workItem, CatchUpPlan plan, DateTime startTime, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        if (plan.StartingCheckpoint is null)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "source checkpoints are unknown; ObjectId catch-up cannot establish safety");
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
        var current = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
        if (current is null || !String.Equals(current.IndexUuid, plan.StartingCheckpoint.IndexUuid, StringComparison.Ordinal)
            || current.Shards.Count != plan.StartingCheckpoint.Shards.Count)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "source identity or shard observations changed during copy");
        if (current.Matches(plan.StartingCheckpoint))
            return current;

        string watermark = ObjectId.GenerateNewId(startTime).ToString();
        foreach (var (shardId, baseline) in plan.StartingCheckpoint.Shards)
        {
            if (!current.Shards.TryGetValue(shardId, out var final) || final.Local < baseline.Local || final.Local != final.Maximum)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    $"source shard {shardId} did not provide a settled change range; quiesce writes before retrying");

            long expected = final.Local - baseline.Local;
            if (expected is 0)
                continue;

            long observed = 0;
            string? scrollId = null;
            try
            {
                while (true)
                {
                    StringResponse response;
                    if (scrollId is null)
                    {
                        string body = JsonSerializer.Serialize(new
                        {
                            size = CHANGED_ID_BATCH_SIZE,
                            _source = new[] { ID_FIELD },
                            sort = new[] { "_doc" },
                            query = new { range = new { _seq_no = new { gt = baseline.Local, lte = final.Local } } }
                        });
                        response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST,
                            $"/{Uri.EscapeDataString(workItem.OldIndex)}/_search?scroll={SCROLL_KEEP_ALIVE}&preference=_shards:{shardId}&allow_partial_search_results=false",
                            PostData.String(body), cancellationToken).AnyContext();
                    }
                    else
                    {
                        response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST, "/_search/scroll",
                            PostData.String(JsonSerializer.Serialize(new { scroll = SCROLL_KEEP_ALIVE, scroll_id = scrollId })), cancellationToken).AnyContext();
                    }
                    using var document = ReindexEvidence.Parse(response, "Reading changed source documents", cancellationToken);
                    var root = document.RootElement;
                    ReindexEvidence.RequireCompleteSearch(root);
                    scrollId = ReindexEvidence.Text(root, "_scroll_id");
                    var hits = ReindexEvidence.Required(ReindexEvidence.Required(root, "hits", JsonValueKind.Object), "hits", JsonValueKind.Array);
                    if (hits.GetArrayLength() is 0)
                        break;
                    if (String.IsNullOrEmpty(scrollId))
                        throw new RepositoryException("Changed-document search did not provide a scroll ID.");
                    observed += hits.GetArrayLength();
                    await progressCallbackAsync(91, $"Checking changes on source shard {shardId}").AnyContext();
                    foreach (var hit in hits.EnumerateArray())
                    {
                        string id = ReindexEvidence.Text(hit, "_id");
                        var source = ReindexEvidence.Required(hit, "_source", JsonValueKind.Object);
                        if (!ObjectId.TryParse(id, out _) || String.CompareOrdinal(id, watermark) < 0
                            || !String.Equals(ReindexEvidence.Text(source, ID_FIELD), id, StringComparison.Ordinal))
                            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                                $"document {id} changed outside the ObjectId catch-up range; use QuiesceSource or a timestamp field");
                    }
                }
            }
            finally
            {
                await ClearScrollAsync(scrollId, CancellationToken.None).AnyContext();
            }

            // Deletes and overwritten versions consume sequence numbers but cannot appear as search hits.
            if (observed != expected)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    $"source shard {shardId} advanced by {expected} operations but only {observed} current documents accounted for them; use QuiesceSource");
        }
        return current;
    }

    /// <summary>
    /// Page size for a complete changed-document scan; this is not a correctness cutoff.
    /// </summary>
    private const int CHANGED_ID_BATCH_SIZE = 1000;

    /// <summary>
    /// Whether a reindex can catch up writes that land during the copy, plus the evidence needed to tell
    /// whether any did.
    /// </summary>
    /// <remarks>
    /// <c>CatchUpIsCreationTimeOnly</c> means the catch-up pass can only find documents by <em>creation</em> time,
    /// so it cannot express an in-place update of a pre-existing document or a delete. It is set for the ObjectId
    /// branch, where the range is on the id itself.
    /// </remarks>
    private sealed record CatchUpPlan(
        bool CanCatchUp,
        bool SourceIsEmpty = false,
        ReindexSourceCheckpoint? StartingCheckpoint = null,
        bool SequenceNumberReadable = false,
        bool InPlace = false,
        bool CatchUpIsCreationTimeOnly = false);

    /// <summary>
    /// Copies documents written to the source while the first pass was running. Throws if this pass does not
    /// complete, so a reindex that skipped the catch-up is never reported as successful.
    /// </summary>
    private async Task<ReindexResult> RunCatchUpPassAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, DateTime? startTime, int startProgress, int endProgress, CancellationToken cancellationToken)
    {
        var result = await InternalReindexAsync(workItem, progressCallbackAsync, startProgress, endProgress, startTime, cancellationToken).AnyContext();
        EnsureCopyCompleted(workItem, result);

        await progressCallbackAsync(endProgress + 1, $"Total: {result.Total:N0} Completed: {result.Completed:N0}").AnyContext();

        return result;
    }

    /// <summary>
    /// The number of settle checks made against a blocked source before giving up.
    /// </summary>
    /// <remarks>
    /// The block API drains writes. Repeated changes indicate an externally disturbed barrier, not a normal
    /// catch-up condition, and cannot be allowed to loop indefinitely.
    /// </remarks>
    private const int MAX_SETTLE_CHECKS = 5;

    /// <summary>Copies the entire settled, blocked source; timestamp and creation-time ranges are insufficient.</summary>
    /// <remarks>
    /// A scripted migration first clears its unpromoted destination so newly no-op or deleted records cannot
    /// survive from the live first pass. Full rescanning is deliberate and its cost scales with index size.
    /// </remarks>
    private async Task<ReindexResult> ConvergeCatchUpAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CatchUpPlan catchUpPlan, CancellationToken cancellationToken)
    {
        if (catchUpPlan.SourceIsEmpty)
            _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Source index was empty when planning; reconciling anyway in case it was written to before the block landed.",
                workItem.OldIndex, workItem.NewIndex);

        await EnsureSourceHasSettledAsync(workItem, progressCallbackAsync, cancellationToken).AnyContext();

        if (!String.IsNullOrEmpty(workItem.Script))
            await ClearDestinationForScriptAsync(workItem, progressCallbackAsync, cancellationToken).AnyContext();

        // startTime is intentionally not used to narrow this pass. See the remarks above.
        var result = await RunCatchUpPassAsync(workItem, progressCallbackAsync, null, 92, 95, cancellationToken).AnyContext();

        _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Reconciled the copy against the blocked source ({Created:N0} created, {Updated:N0} rewritten of {Total:N0} matched).",
            workItem.OldIndex, workItem.NewIndex, result.Created, result.Updated, result.Total);
        return result;
    }

    /// <summary>Requires stable per-primary checkpoint vectors after the acknowledged write barrier.</summary>
    /// <remarks>The add-block API drains in-flight writes. Checkpoints detect a broken or externally removed barrier.</remarks>
    private async Task EnsureSourceHasSettledAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        ReindexSourceCheckpoint? previous = null;

        for (int check = 1; check <= MAX_SETTLE_CHECKS; check++)
        {
            await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
            ReindexSourceCheckpoint? current = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();

            if (current is null)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    $"Writes to {workItem.OldIndex} are blocked but its sequence numbers could not be read, so it could not be confirmed to have stopped changing. Refusing to promote {workItem.NewIndex}; {workItem.OldIndex} is unchanged and still serving the alias.");

            if (previous is not null && current.Matches(previous))
                return;

            if (previous is not null)
                _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Source sequence number moved from {Previous:N0} to {Current:N0} after the write block was applied; re-checking before reconciling.",
                    workItem.OldIndex, workItem.NewIndex, previous, current);

            previous = current;

            // Keeps the caller's reindex lock renewed across the checks.
            await progressCallbackAsync(92, $"Waiting for {workItem.OldIndex} to settle before reconciling").AnyContext();
        }

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
            $"{workItem.OldIndex} kept changing across {MAX_SETTLE_CHECKS} checks even though writes to it are blocked, so the copy to {workItem.NewIndex} could not be proven complete. Refusing to promote {workItem.NewIndex}; {workItem.OldIndex} is unchanged and still serving the alias.");
    }

    /// <summary>
    /// The number of destination documents examined per batch when reconciling deletes.
    /// </summary>
    private const int DELETE_RECONCILE_BATCH_SIZE = 1000;

    /// <summary>A full source recopy can overwrite existing keys, but cannot remove keys left by an earlier attempt.</summary>
    private async Task VerifyExistingDestinationAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        if (await GetDocumentCountAsync(workItem.NewIndex, cancellationToken).AnyContext() is 0)
            return;

        if (!String.IsNullOrWhiteSpace(workItem.Script))
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                "a scripted full copy requires an empty destination or QuiesceSource to rebuild transformed output");

        await foreach (var keys in ReadDestinationKeysAsync(workItem.NewIndex, cancellationToken).ConfigureAwait(false))
        {
            var missing = await GetIdsMissingFromSourceAsync(workItem.OldIndex, keys, cancellationToken).AnyContext();
            if (missing.Count > 0)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    "the destination contains documents absent from the source; use an empty destination or QuiesceSource to reconcile it");

            await progressCallbackAsync(0, "Checking previously copied destination documents").AnyContext();
        }
    }

    /// <summary>Deletes destination identities absent from the blocked source, preserving custom routing.</summary>
    /// <remarks>
    /// Equal counts do not establish equal membership. Every destination batch is checked, and each lookup and
    /// deletion must succeed. Scripted copies instead rebuild an empty destination in their final pass.
    /// </remarks>
    private async Task ReconcileDeletesAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        if (!String.IsNullOrEmpty(workItem.Script))
            return;

        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();

        long destinationCount = await GetDocumentCountAsync(workItem.NewIndex, cancellationToken).AnyContext();

        long deleted = 0;
        long examined = 0;
        await foreach (var ids in ReadDestinationKeysAsync(workItem.NewIndex, cancellationToken).ConfigureAwait(false))
        {
            examined += ids.Count;
            var missing = await GetIdsMissingFromSourceAsync(workItem.OldIndex, ids, cancellationToken).AnyContext();
            if (missing.Count > 0)
            {
                await DeleteDocumentsAsync(workItem, missing, cancellationToken).AnyContext();
                deleted += missing.Count;
            }
            await progressCallbackAsync(96, $"Reconciling deletes: examined {examined:N0} of {destinationCount:N0}, removed {deleted:N0}").AnyContext();
        }

        _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Removed {Deleted:N0} document(s) from the destination that had been deleted from the source during the copy.",
            workItem.OldIndex, workItem.NewIndex, deleted);

        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
        await progressCallbackAsync(96, $"Reconciled {deleted:N0} delete(s) that happened during the copy").AnyContext();
    }

    private async IAsyncEnumerable<List<ReindexDocumentBatch.Key>> ReadDestinationKeysAsync(string index, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? scrollId = null;
        try
        {
            while (true)
            {
                var (keys, nextScrollId) = await GetNextDestinationIdBatchAsync(index, scrollId, cancellationToken).AnyContext();
                scrollId = nextScrollId;
                if (keys.Count is 0)
                    yield break;
                yield return keys;
            }
        }
        finally
        {
            await ClearScrollAsync(scrollId, CancellationToken.None).AnyContext();
        }
    }

    /// <summary>Reads a complete scroll page, preserving custom routing in every document key.</summary>
    private async Task<(List<ReindexDocumentBatch.Key> Ids, string? ScrollId)> GetNextDestinationIdBatchAsync(string index, string? scrollId, CancellationToken cancellationToken)
    {
        StringResponse response;
        if (scrollId is null)
        {
            response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST,
                $"/{Uri.EscapeDataString(index)}/_search?scroll={SCROLL_KEEP_ALIVE}&allow_partial_search_results=false",
                PostData.String(JsonSerializer.Serialize(new { size = DELETE_RECONCILE_BATCH_SIZE, _source = false, stored_fields = new[] { "_routing" }, sort = new[] { "_doc" } })), cancellationToken).AnyContext();
        }
        else
        {
            response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST, "/_search/scroll",
                PostData.String(JsonSerializer.Serialize(new { scroll = SCROLL_KEEP_ALIVE, scroll_id = scrollId })), cancellationToken).AnyContext();
        }
        using var document = ReindexEvidence.Parse(response, "Reading destination document keys", cancellationToken);
        var root = document.RootElement;
        ReindexEvidence.RequireCompleteSearch(root);
        string nextScroll = ReindexEvidence.Text(root, "_scroll_id");
        var hits = ReindexEvidence.Required(ReindexEvidence.Required(root, "hits", JsonValueKind.Object), "hits", JsonValueKind.Array);
        if (hits.GetArrayLength() > 0 && String.IsNullOrEmpty(nextScroll))
            throw new RepositoryException("Destination search did not provide a scroll ID.");
        var keys = new List<ReindexDocumentBatch.Key>(hits.GetArrayLength());
        foreach (var hit in hits.EnumerateArray())
            keys.Add(ReindexDocumentBatch.ReadKey(hit));
        return (keys, nextScroll);
    }

    private const string SCROLL_KEEP_ALIVE = "2m";

    /// <summary>
    /// Releases the scroll context. Best effort: it expires on its own, so a failure here is not worth failing a
    /// migration that has otherwise succeeded.
    /// </summary>
    private async Task ClearScrollAsync(string? scrollId, CancellationToken cancellationToken)
    {
        if (scrollId is null)
            return;

        try
        {
            using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            cancellationToken = cleanup.Token;
            await _client.Transport
                .RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.DELETE, "/_search/scroll",
                    PostData.String($"{{\"scroll_id\":{JsonSerializer.Serialize(scrollId)}}}"), cancellationToken)
                .AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Could not clear the scroll used to reconcile deletes; it will expire on its own.");
        }
    }

    /// <summary>Only an explicit, error-free absence response authorizes deleting a destination key.</summary>
    /// <remarks>
    /// Request routing explicitly: with source retrieval disabled and no stored fields requested,
    /// Elasticsearch can skip its stored-field loader and omit routing even for a routed document.
    /// That omission must not be mistaken for a change of document identity.
    /// </remarks>
    private async Task<List<ReindexDocumentBatch.Key>> GetIdsMissingFromSourceAsync(string index, List<ReindexDocumentBatch.Key> ids, CancellationToken cancellationToken)
    {
        var docs = ids.Select(key =>
        {
            var item = new Dictionary<string, object> { ["_id"] = key.Id };
            if (key.Routing is not null)
                item["routing"] = key.Routing;
            return item;
        });
        var response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST,
            $"/{Uri.EscapeDataString(index)}/_mget?_source=false&stored_fields=_routing",
            PostData.String(JsonSerializer.Serialize(new { docs })), cancellationToken).AnyContext();
        using var document = ReindexEvidence.Parse(response, "Reading source document presence", cancellationToken);
        return ReindexDocumentBatch.ReadMissing(index, ids, document.RootElement);
    }

    /// <summary>Deletes exact routed keys and validates every bulk result.</summary>
    private async Task DeleteDocumentsAsync(ReindexWorkItem workItem, List<ReindexDocumentBatch.Key> ids, CancellationToken cancellationToken)
    {
        if (ids.Count is 0)
            return;
        var request = new StringBuilder();
        foreach (var key in ids)
        {
            var metadata = new Dictionary<string, object> { ["_index"] = workItem.NewIndex, ["_id"] = key.Id };
            if (key.Routing is not null)
                metadata["routing"] = key.Routing;
            request.Append(JsonSerializer.Serialize(new { delete = metadata })).Append('\n');
        }
        var response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.POST, "/_bulk",
            PostData.String(request.ToString()), cancellationToken).AnyContext();
        using var document = ReindexEvidence.Parse(response, "Deleting stale destination documents", cancellationToken);
        ReindexDocumentBatch.RequireSuccessfulDeletes(workItem.NewIndex, ids, document.RootElement);
    }

    private async Task<long> GetDocumentCountAsync(string index, CancellationToken cancellationToken)
    {
        var response = await _client.CountAsync<object>(d => d.Indices(index), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogRequest(response);

        if (!response.IsValidResponse || response.Shards is null || response.Shards.Failed > 0
            || response.Shards.Total <= 0 || response.Shards.Successful != response.Shards.Total || response.Count < 0)
            throw new RepositoryException($"Error reading the complete document count for {index}: {response.ElasticsearchServerError}");

        return response.Count;
    }

    /// <summary>Requires exact output cardinality from the final blocked-source copy.</summary>
    private async Task EnsureDocumentCountsMatchAsync(ReindexWorkItem workItem, ReindexResult finalPass, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
        long sourceCount = await GetDocumentCountAsync(workItem.OldIndex, cancellationToken).AnyContext();
        long destinationCount = await GetDocumentCountAsync(workItem.NewIndex, cancellationToken).AnyContext();
        long expected = finalPass.Total - finalPass.Noops - finalPass.Deleted;
        if (sourceCount != finalPass.Total || expected < 0 || destinationCount != expected)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                $"expected {expected} output documents from {sourceCount} source documents, but found {destinationCount}; refusing promotion");
        await progressCallbackAsync(98, "Verified final copy accounting and exact document counts").AnyContext();
    }

    /// <summary>Removes first-pass remnants before a scripted final pass can deliberately noop or delete them.</summary>
    private async Task ClearDestinationForScriptAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
        await foreach (var keys in ReadDestinationKeysAsync(workItem.NewIndex, cancellationToken).ConfigureAwait(false))
        {
            await DeleteDocumentsAsync(workItem, keys, cancellationToken).AnyContext();
            await progressCallbackAsync(92, "Clearing first-pass output before the scripted final copy").AnyContext();
        }
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
        if (await GetDocumentCountAsync(workItem.NewIndex, cancellationToken).AnyContext() is not 0)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "scripted final-pass destination could not be emptied");
    }

    /// <summary>
    /// Compares source and destination document counts after the copy and reports whether the destination
    /// looks complete, which is the precondition for deleting the source.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is a coarse safety net, not proof of completeness. A count mismatch is advisory on this path. By the time it
    /// runs the aliases have already been switched, so writes - including hard deletes - land on the
    /// destination while the source is frozen. A legitimately complete reindex can therefore end up with fewer
    /// documents than its source, and treating that as a failure would ask callers to retry a reindex that
    /// would resurrect the deleted documents. In the other direction, documents written to the destination
    /// after the cutover can offset documents that genuinely failed to copy, hiding a real shortfall.
    /// </para>
    /// <para>
    /// Per-pass accounting is checked in
    /// <see cref="InternalReindexAsync"/>, which compares the copy task's own report of what it matched
    /// against what it did. That checks task completion, not consistency against concurrent application writes.
    /// </para>
    /// </remarks>
    /// <returns>
    /// <c>false</c> when the destination is short or a count could not be read, in which case the source is
    /// kept for inspection.
    /// </returns>
    private async Task<bool> VerifyDocumentCountsAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        if (workItem.OldIndex == workItem.NewIndex)
            return true;

        long sourceCount;
        long destinationCount;
        try
        {
            await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();
            destinationCount = await GetDocumentCountAsync(workItem.NewIndex, cancellationToken).AnyContext();
            sourceCount = await GetDocumentCountAsync(workItem.OldIndex, cancellationToken).AnyContext();
        }
        catch (RepositoryException ex)
        {
            // The alias already moved, so retain the source rather than declaring partial refresh/count
            // evidence sufficient for cleanup. This advisory path does not certify live-write consistency.
            _logger.LogWarning(ex, "Could not verify the reindex of {OldIndex} -> {NewIndex}; keeping the source because refresh or count evidence was incomplete.", workItem.OldIndex, workItem.NewIndex);
            return false;
        }

        await progressCallbackAsync(98, $"Old Docs: {sourceCount} New Docs: {destinationCount}").AnyContext();
        if (destinationCount == sourceCount)
            return true;

        // Scripts and writes through the already-switched alias can legitimately change cardinality.
        _logger.LogWarning("Reindex of {OldIndex} -> {NewIndex} found different document counts ({OldCount:N0} -> {NewCount:N0}). Keeping the source for verification.",
            workItem.OldIndex, workItem.NewIndex, sourceCount, destinationCount);

        return false;
    }

    private enum SampleIdStatus { Found, Empty, Failed }

    /// <summary>Reads a generation-bound vector for every primary shard, or reports missing evidence.</summary>
    private async Task<ReindexSourceCheckpoint?> TryGetSourceCheckpointAsync(string index, CancellationToken cancellationToken)
    {
        try
        {
            return await ReindexSourceCheckpoint.ReadAsync(_client, index, cancellationToken).AnyContext();
        }
        catch (RepositoryException ex)
        {
            _logger.LogWarning(ex, "Could not read complete source checkpoints for {Index}", index);
            return null;
        }
    }

    private sealed record SampleIdResult(SampleIdStatus Status, string? Id = null, string? Error = null, Exception? Exception = null);

    private async Task<SampleIdResult> GetSampleDocumentIdAsync(string index, CancellationToken cancellationToken)
    {
        var response = await _client.SearchAsync<IDictionary<string, object>>(d => d
            .Indices(index)
            .Source(new SourceConfig(false))
            .Size(1), cancellationToken
        ).AnyContext();

        _logger.LogRequest(response);

        cancellationToken.ThrowIfCancellationRequested();
        if (!response.IsValidResponse || response.TimedOut || response.Shards is null || response.Shards.Failed > 0)
            return new SampleIdResult(SampleIdStatus.Failed, Error: response.GetErrorMessage("Search failed or was incomplete"), Exception: response.OriginalException());

        if (!response.Hits.Any())
            return new SampleIdResult(SampleIdStatus.Empty);

        return new SampleIdResult(SampleIdStatus.Found, Id: response.Hits.First().Id);
    }
}
