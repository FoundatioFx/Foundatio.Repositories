using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Clients.Elasticsearch.Tasks;
using Elastic.Transport;
using Elastic.Transport.Products.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Utility;
using Foundatio.Resilience;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch;

public partial class ElasticReindexer
{
    private const int MAX_STATUS_FAILS = 10;

    /// <summary>Fails a migration when a copy pass did not account for every document.</summary>
    private void EnsureCopyCompleted(ReindexWorkItem workItem, ReindexResult result)
    {
        if (result.Outcome is ReindexOutcome.Completed)
            return;

        string reason = result.FailureReason ?? $"the copy stopped with outcome {result.Outcome}";
        _logger.LogError("Reindex of {OldIndex} -> {NewIndex} did not complete ({Outcome}): {Reason}. Total: {Total:N0} Completed: {Completed:N0} Failures: {Failures:N0}",
            workItem.OldIndex, workItem.NewIndex, result.Outcome, reason, result.Total, result.Completed, result.Failures);

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, reason);
    }

    private async Task<ReindexResult> InternalReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, int startProgress, int endProgress, DateTime? startTime, CancellationToken cancellationToken)
    {
        // Refresh before reading. Elasticsearch only makes writes visible to search once they are
        // refreshed (every second by default, and not at all for an index with no active searches). The copy's
        // source query is a search, so without this the copy can silently skip documents that were already
        // written. This runs for every pass, not just the catch-up pass.
        await RefreshForCopyAsync(workItem, cancellationToken).AnyContext();

        var query = GetResumeQuery(workItem.TimestampField, startTime);

        await using var taskLease = await ReindexTaskLease.AcquireAsync(_client, workItem, _logger, cancellationToken).AnyContext();
        var result = await _client.ReindexAsync(d =>
        {
            d.Source(src =>
            {
                src.Indices(workItem.OldIndex);
                if (query != null)
                    src.Query(query);
                if (workItem.ReindexBatchSize.HasValue)
                    src.Size(workItem.ReindexBatchSize.Value);
            });
            d.Dest(dest => dest.Index(workItem.NewIndex));
            d.Conflicts(Conflicts.Proceed);
            d.WaitForCompletion(false);

            // Reindex submission is non-idempotent: a retry after Elasticsearch accepted the first request
            // can create a second untracked task. In the pinned transport, request-local MaxRetries is ignored
            // unless ForceNode is set, so select one eligible node first and pin this dispatch to it.
            d.RequestConfiguration(r => SingleAttemptRequest.Configure(_client, r));

            if (workItem.ReindexRequestsPerSecond.HasValue)
                d.RequestsPerSecond(workItem.ReindexRequestsPerSecond.Value);

            if (!String.IsNullOrWhiteSpace(workItem.Script))
                d.Script(new Script { Source = workItem.Script });
        }, cancellationToken).AnyContext();

        if (result.Task is null)
        {
            // A definite API rejection did not start a task. Transport failures and missing task IDs remain
            // fenced by the durable dispatch intent because the request might have been accepted.
            if (SingleAttemptRequest.RejectedBeforeExecution(result))
                taskLease.MarkTerminal();
            string reason = result.ElasticsearchServerError?.Error?.Reason ?? "Unknown";
            _logger.LogError("Reindex failed to start - no task returned. Response valid: {IsValid}, Reason: {Reason}",
                result.IsValidResponse, reason);
            _logger.LogErrorRequest(result, "Reindex failed");

            return new ReindexResult
            {
                Outcome = ReindexOutcome.NotStarted,
                FailureReason = $"Elasticsearch did not return a reindex task; dispatch may be ambiguous ({reason})."
            };
        }

        await taskLease.RecordTaskAsync(result.Task.FullyQualifiedId).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogInformation("Reindex Task Id: {ReindexTaskId}", result.Task.FullyQualifiedId);
        _logger.LogRequest(result);
        long totalDocs = result.Total ?? 0;

        var outcome = ReindexOutcome.Abandoned;
        string? failureReason = null;
        TaskReindexResult? lastReindexResponse = null;
        int statusGetFails = 0;
        long lastExamined = 0;
        var noProgressTimeout = GetNoProgressTimeout(workItem);
        var sw = Stopwatch.StartNew();
        do
        {
            // Cancellation is a throwing concept everywhere in this method. Checking at the loop head means
            // there is exactly one cancellation exit, so the copy can never fall out of the loop and be
            // reported to the caller as a non-cancelled, unsuccessful-but-silent result.
            cancellationToken.ThrowIfCancellationRequested();

            var status = await _client.Tasks.GetAsync(CreateStatusRequest(result.Task.FullyQualifiedId), cancellationToken).AnyContext();
            cancellationToken.ThrowIfCancellationRequested();
            if (status.IsValidResponse)
            {
                if (status.Completed)
                    taskLease.MarkTerminal();
                _logger.LogRequest(status);
            }
            else
            {
                _logger.LogErrorRequest(status, "Error getting task status while reindexing: {OldIndex} -> {NewIndex}", workItem.OldIndex, workItem.NewIndex);
                statusGetFails++;

                if (statusGetFails > MAX_STATUS_FAILS)
                {
                    _logger.LogError("Failed to get the status {FailureCount} times in a row for reindex task {ReindexTaskId} reindexing {OldIndex} -> {NewIndex}",
                        statusGetFails, result.Task.FullyQualifiedId, workItem.OldIndex, workItem.NewIndex);
                    failureReason = $"Could not read the status of reindex task {result.Task.FullyQualifiedId} {statusGetFails} times in a row, so the copy could not be confirmed complete.";
                    break;
                }

                // Back off before retrying so a struggling cluster (e.g. rejecting requests due to
                // indexing pressure) isn't hammered with an immediate retry.
                await Task.Delay(GetStatusRetryDelay(statusGetFails), _timeProvider, cancellationToken).AnyContext();
                continue;
            }

            statusGetFails = 0;

            // The reindex sub-response (the per-document failures and the created/updated/deleted/noop counters that
            // completeness is judged on) is only present in the raw body, so this must be readable. Treating an
            // unreadable body as "no failures" is exactly how a lossy reindex reports success.
            if (!TryReadReindexStatus(status, out var response, out string? readFailureReason))
            {
                outcome = ReindexOutcome.Abandoned;
                failureReason = readFailureReason;
                break;
            }

            if (response?.Error is not null)
            {
                _logger.LogError("Error reindex: {Type}, {Reason}, Cause: {CausedBy} Stack: {Stack}", response.Error.Type, response.Error.Reason, response.Error.CausedBy?.Reason, String.Join("\r\n", response.Error.ScriptStack ?? new List<string>()));
                outcome = ReindexOutcome.Failed;
                failureReason = $"The reindex task failed: {response.Error.Type}: {response.Error.Reason}";
                break;
            }

            lastReindexResponse = response?.Response;

            var taskStatus = TaskStatusValues.From(status.Task.Status, _logger);

            // restart the stop watch if there was progress made
            if (taskStatus.Examined > lastExamined)
                sw.Restart();
            lastExamined = taskStatus.Examined;

            string lastMessage = $"[{workItem.NewIndex}] Total: {taskStatus.Total:N0} Completed: {taskStatus.Converged:N0} VersionConflicts: {taskStatus.VersionConflicts:N0}";
            await progressCallbackAsync(CalculateProgress(taskStatus.Total, taskStatus.Converged, startProgress, endProgress), lastMessage).AnyContext();

            if (status.Completed && response?.Error is null)
            {
                // A completed task must have published its counters. Without them the accounting check below
                // has nothing to compare (total and completed both read 0) and would pass vacuously, reporting
                // a copy whose outcome was never actually read as a complete reindex. Fail closed instead: the
                // old index is kept and the caller is told, which is recoverable, whereas promoting an
                // unverified destination is not.
                if (lastReindexResponse is null)
                {
                    outcome = ReindexOutcome.Abandoned;
                    failureReason = "the reindex task reported completion but its status carried no reindex response, so the number of documents copied could not be verified";
                    break;
                }

                outcome = ReindexOutcome.Completed;
                break;
            }

            // waited longer than noProgressTimeout (extended beyond the 10 minute default when
            // ReindexRequestsPerSecond makes Elasticsearch's own inter-batch pause longer than that) with
            // no progress made
            if (sw.Elapsed > noProgressTimeout)
            {
                _logger.LogError("Timed out waiting for reindex {OldIndex} -> {NewIndex}. NoProgressTimeout: {NoProgressTimeout}", workItem.OldIndex, workItem.NewIndex, noProgressTimeout);
                failureReason = $"The reindex task examined no new documents for {noProgressTimeout}, so it was treated as stalled and abandoned.";
                break;
            }

            var timeToWait = TimeSpan.FromSeconds(totalDocs < 100000 ? 1 : 10);
            if (taskStatus.Total < 100)
                timeToWait = TimeSpan.FromMilliseconds(100);

            await Task.Delay(timeToWait, _timeProvider, cancellationToken).AnyContext();
        } while (true);
        sw.Stop();

        if (outcome is not ReindexOutcome.Completed)
        {
            _logger.LogError("Reindex abandoned for {OldIndex} -> {NewIndex}. ReindexTaskId: {ReindexTaskId}, StatusFails: {StatusFails}, LastExamined: {LastExamined}, TotalDocs: {TotalDocs}, Elapsed: {Elapsed}",
                workItem.OldIndex, workItem.NewIndex, result.Task.FullyQualifiedId, statusGetFails, lastExamined, totalDocs, sw.Elapsed);

        }

        long failures = 0;
        if (lastReindexResponse?.Failures is { Count: > 0 })
        {
            _logger.LogError("Error while reindexing result");

            if (await CreateFailureIndexAsync(workItem, cancellationToken).AnyContext())
            {
                foreach (var failure in lastReindexResponse.Failures)
                {
                    await HandleFailureAsync(workItem, failure, cancellationToken).AnyContext();
                    failures++;
                }
            }
            // Documents that could not be copied mean the destination is short, whatever the task reported
            // about its own completion.
            var firstFailure = lastReindexResponse.Failures.First();
            outcome = ReindexOutcome.Failed;
            failureReason = $"{lastReindexResponse.Failures.Count:N0} document(s) failed to copy from {workItem.OldIndex} to {workItem.NewIndex}. First failure: {firstFailure.Cause?.Reason ?? "unknown"}";
        }

        long total = lastReindexResponse?.Total ?? 0;
        long versionConflicts = lastReindexResponse?.VersionConflicts ?? 0;
        long completed = checked((lastReindexResponse?.Created ?? 0) + (lastReindexResponse?.Updated ?? 0) + (lastReindexResponse?.Noops ?? 0) + (lastReindexResponse?.Deleted ?? 0));

        // The copy must account for every document it matched. This is the one completeness check that cannot
        // race with live traffic, because it compares the task's own report of what it matched against its own
        // report of what it did - unlike comparing index document counts, which the alias cutover makes
        // unreliable (see VerifyDocumentCountsAsync).
        if (outcome is ReindexOutcome.Completed && (decimal)completed + versionConflicts != total)
        {
            long unaccounted = total - (completed + versionConflicts);
            outcome = ReindexOutcome.Failed;
            failureReason = $"the copy task reported it finished but only accounted for {completed + versionConflicts:N0} of the {total:N0} document(s) it matched, leaving {unaccounted:N0} unaccounted for";
        }

        if (outcome is ReindexOutcome.Completed && (versionConflicts > 0 || lastReindexResponse?.TimedOut is true))
        {
            outcome = ReindexOutcome.Failed;
            failureReason = "the copy timed out or left version conflicts unresolved";
        }

        string message = $"Total: {total:N0} Completed: {completed:N0} VersionConflicts: {versionConflicts:N0}";
        await progressCallbackAsync(CalculateProgress(total, completed, startProgress, endProgress), message).AnyContext();
        return new ReindexResult
        {
            Total = total,
            Completed = completed,
            Created = lastReindexResponse?.Created ?? 0,
            Updated = lastReindexResponse?.Updated ?? 0,
            Deleted = lastReindexResponse?.Deleted ?? 0,
            Noops = lastReindexResponse?.Noops ?? 0,
            Failures = failures,
            Outcome = outcome,
            FailureReason = failureReason
        };
    }

    /// <summary>
    /// Builds the task-status request used to poll a running reindex, opting this single request into keeping
    /// the raw response body.
    /// </summary>
    /// <remarks>
    /// The reindex sub-response - the per-document <c>failures</c> array and the created/updated/deleted/noop counters
    /// that completeness is judged on - is not modeled by the client's typed <c>GetTasksResponse</c>, so it has
    /// to be read out of the raw JSON. The transport only retains that JSON when direct streaming is disabled,
    /// which is off by default, so without asking for it here failure detection silently degrades to "no
    /// failures found" on any normally-configured client and a lossy reindex reports success. Scoping it to
    /// this request keeps the buffering cost off every other call.
    /// </remarks>
    private static GetTasksRequest CreateStatusRequest(string taskId)
    {
        return new GetTasksRequest(taskId)
        {
            RequestConfiguration = new RequestConfiguration { DisableDirectStreaming = true }
        };
    }

    /// <summary>
    /// Reads the reindex sub-response out of a task-status response.
    /// </summary>
    /// <returns>
    /// <c>true</c> when the status was readable, with <paramref name="response"/> set to the reindex payload
    /// (which is legitimately <c>null</c> before Elasticsearch has published one). <c>false</c> when the body
    /// could not be read at all, meaning the copy's outcome is unknown and must not be reported as complete.
    /// </returns>
    private bool TryReadReindexStatus(GetTasksResponse status, out TaskWithReindexResponse? response, out string? failureReason)
    {
        response = null;
        failureReason = null;

        if (status.ApiCallDetails?.ResponseBodyInBytes is null)
        {
            _logger.LogError("Task status response for reindex task did not include a body, so document failures could not be read");
            failureReason = "The reindex task status was returned without a response body, so whether any documents failed to copy could not be determined.";
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(status.ApiCallDetails.ResponseBodyInBytes);
            var root = document.RootElement;
            if (root.ValueKind is not JsonValueKind.Object)
                throw new RepositoryException("Task response is not an object.");
            if (status.Completed)
                ReindexEvidence.RequireCompletedCopy(root);
            response = status.DeserializeRaw<TaskWithReindexResponse>(_serializer);
            return response is not null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to deserialize the task status response while reindexing");
            failureReason = $"The reindex task status could not be parsed ({ex.Message}), so whether any documents failed to copy could not be determined.";
            return false;
        }
    }

    /// <summary>Requires a complete refresh of the source before any copy or verification.</summary>
    private async Task RefreshForCopyAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        var source = await _client.Indices.RefreshAsync(Indices.Index(workItem.OldIndex), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogRequest(source);
        if (!source.IsValidResponse || source.Shards is null || source.Shards.Failed > 0 || source.Shards.Total <= 0 || source.Shards.Successful <= 0)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                "the source refresh failed or returned incomplete shard results; the copy cannot see all acknowledged writes");

        if (String.Equals(workItem.OldIndex, workItem.NewIndex, StringComparison.Ordinal))
            return;

        // An absent destination is allowed only before its first copy.
        var destination = await _client.Indices.RefreshAsync(Indices.Index(workItem.NewIndex), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogRequest(destination);
        if (destination.ApiCallDetails?.HttpStatusCode is 404)
            return;
        if (!destination.IsValidResponse || destination.Shards is null || destination.Shards.Failed > 0
            || destination.Shards.Total <= 0 || destination.Shards.Successful <= 0)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                "the destination refresh failed or returned incomplete shard results");
    }

    private async Task<bool> CreateFailureIndexAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        string errorIndex = GetFailureIndexName(workItem.NewIndex);
        var existing = await _client.Indices.GetAsync(Indices.Index(errorIndex),
            request => request.LimitToNamesAndAliases().IgnoreUnavailable(), cancellationToken).AnyContext();
        _logger.LogRequest(existing);
        if (existing.IsValidResponse && existing.Indices is { Count: > 0 } matches)
        {
            if (matches.Count is 1 && matches.Values.Single().Aliases.HasExactHiddenAlias(ErrorIndexOwnershipAlias))
                return true;

            _logger.LogError("Refusing to write failure documents to {ErrorIndex} because it does not resolve to a single Foundatio-owned index.", errorIndex);
            return false;
        }

        if (!existing.IsValidResponse && existing.ApiCallDetails?.HttpStatusCode is not 404)
        {
            _logger.LogErrorRequest(existing, "Error checking if error index exists");
            return false;
        }

        // `dynamic: false` used to leave this index unsearchable, so the one artifact that records which
        // documents failed to copy could not be queried to find them. The diagnostic fields are mapped
        // explicitly instead, and the copied document body is stored but not indexed - it has an arbitrary,
        // per-repository shape, so indexing it risks mapping conflicts and field-count explosions in the very
        // index being relied on for recovery. It is still returned in _source when the failure is read.
        var createResponse = await _client.Indices.CreateAsync(errorIndex, d => d
            .Mappings(md => md
                .Dynamic(DynamicMapping.Strict)
                .Properties<object>(p => p
                    .Keyword("index")
                    .Keyword("source_index")
                    .Keyword("id")
                    .LongNumber("version")
                    .Keyword("routing")
                    .IntegerNumber("status")
                    .Boolean("found")
                    .Date("created_utc")
                    .Object("cause", o => o
                        .Properties(cp => cp
                            .Keyword("type")
                            .Text("reason")
                            .Text("stack_trace", t => t.Index(false))))
                    .Object("source", o => o.Enabled(false))))
            .Aliases(a => a.Add(ErrorIndexOwnershipAlias, new Alias { IsHidden = true })), cancellationToken).AnyContext();
        if (!createResponse.IsValidResponse)
        {
            _logger.LogErrorRequest(createResponse, "Unable to create error index");
            return false;
        }

        _logger.LogRequest(createResponse);
        return true;
    }

    private async Task HandleFailureAsync(ReindexWorkItem workItem, BulkIndexByScrollFailure failure, CancellationToken cancellationToken)
    {
        _logger.LogError("Error reindexing document {Index}/{Id}: [{Status}] {Message}", workItem.OldIndex, failure.Id, failure.Status, failure.Cause?.Reason);

        if (String.IsNullOrEmpty(failure.Id))
        {
            _logger.LogWarning("Skipping error document fetch: failure has no document Id");
            return;
        }

        var gr = await _client.GetAsync<object>(new GetRequest(workItem.OldIndex, failure.Id), cancellationToken).AnyContext();

        if (!gr.IsValidResponse)
        {
            _logger.LogErrorRequest(gr, "Error getting document {Index}/{Id}", workItem.OldIndex, failure.Id);
            return;
        }

        _logger.LogRequest(gr);
        var errorDocument = new ReindexFailure
        {
            Index = failure.Index,
            SourceIndex = workItem.OldIndex,
            Id = failure.Id,
            Version = gr.Version,
            Routing = gr.Routing,
            Source = gr.Source,
            Status = failure.Status,
            Found = gr.Found,
            CreatedUtc = _timeProvider.GetUtcNow().UtcDateTime,
            Cause = new ReindexFailureCause
            {
                Type = failure.Cause?.Type,
                Reason = failure.Cause?.Reason,
                StackTrace = failure.Cause?.StackTrace
            }
        };

        string errorIndex = GetFailureIndexName(workItem.NewIndex);

        // Keyed by source document id so a retried reindex overwrites the previous record for the same
        // document instead of accumulating a duplicate per attempt.
        var indexResponse = await _client.IndexAsync(errorDocument, i => i.Index(errorIndex).Id(failure.Id), cancellationToken).AnyContext();
        if (indexResponse.IsValidResponse)
            _logger.LogRequest(indexResponse);
        else
            _logger.LogErrorRequest(indexResponse, "Error indexing document {Index}/{Id}", errorIndex, gr.Id);
    }

    /// <summary>
    /// Builds the source query for a copy pass, or <c>null</c> to copy every document.
    /// </summary>
    /// <remarks>
    /// A pass is only ever narrowed by an <em>explicit</em> start time: <see cref="ReindexWorkItem.StartUtc"/>
    /// from the caller, or the timestamp the copy began at for the catch-up pass. It is deliberately never
    /// narrowed by inspecting the destination.
    /// <para>
    /// Progress used to be inferred by reading the newest timestamp already present in the destination and
    /// copying only documents at or after it. That is unsound, and it is the cause of the silent data loss this
    /// class was rewritten to prevent: Elasticsearch reindex copies in unordered doc order, so an interrupted
    /// pass leaves an arbitrary subset behind. If that subset happened to include the newest document, the
    /// watermark concluded there was nothing older left to copy and the run "succeeded" against a destination
    /// missing most of its documents. Sorting the copy is not a workaround either - reindex sort was deprecated
    /// in 7.6 and was never guaranteed to index in order. Recopying everything is the correct fail-safe: the
    /// source is the source of truth and reindex writes by document id, so a full recopy converges.
    /// </para>
    /// </remarks>
    private static Query? GetResumeQuery(string? timestampField, DateTime? startTime)
    {
        if (!startTime.HasValue)
            return null;

        return CreateRangeQuery(new QueryDescriptor<object>(), timestampField, startTime);
    }

    private static Query? CreateRangeQuery(QueryDescriptor<object> descriptor, string? timestampField, DateTime? startTime)
    {
        if (!startTime.HasValue)
            return descriptor;

        var start = startTime.Value;

        if (!String.IsNullOrEmpty(timestampField))
            return descriptor.Range(dr => dr.Date(drr => drr.Field(timestampField).Gte(start)));

        return descriptor.Range(dr => dr.Term(tr => tr.Field(ID_FIELD).Gte(ObjectId.GenerateNewId(start).ToString())));
    }

    private int CalculateProgress(long total, long completed, int startProgress = 0, int endProgress = 100)
    {
        if (total == 0) return startProgress;
        return startProgress + (int)((100 * (double)completed / total) * (((double)endProgress - startProgress) / 100));
    }

    private static readonly Func<int, TimeSpan> _statusRetryExponentialDelay = ResiliencePolicy.ExponentialDelay(TimeSpan.FromSeconds(1));
    private static readonly TimeSpan _maxStatusRetryDelay = TimeSpan.FromSeconds(30);

    // Any attempt count at or beyond this already saturates the exponential delay past _maxStatusRetryDelay
    // (2^(6-1) = 32s > 30s cap), so clamping here is purely overflow-safety headroom for Math.Pow, not a
    // behavioral limit. It intentionally isn't tied to MAX_STATUS_FAILS - those are separate concerns that
    // happen to share the same value today.
    private const int MaxAttemptsForDelayCalculation = 10;

    /// <summary>
    /// Computes the backoff delay before retrying a failed task status check, e.g. after Elasticsearch
    /// rejects the request due to indexing pressure (HTTP 429). Grows exponentially starting at 1 second,
    /// caps at 30 seconds so repeated failures don't hammer a struggling cluster, and applies +/-25% jitter
    /// (matching <see cref="ResiliencePolicy"/>'s own jitter formula) so multiple reindex operations failing
    /// at the same time due to a cluster-wide condition don't retry in lockstep.
    /// </summary>
    internal static TimeSpan GetStatusRetryDelay(int failedAttempts)
    {
        int clampedAttempts = Math.Clamp(failedAttempts, 1, MaxAttemptsForDelayCalculation);
        var delay = _statusRetryExponentialDelay(clampedAttempts);

        double offset = delay.TotalMilliseconds * 0.25;
        double jitteredMilliseconds = delay.TotalMilliseconds + (delay.TotalMilliseconds * 0.5 * Random.Shared.NextDouble() - offset);
        delay = TimeSpan.FromMilliseconds(Math.Max(0, jitteredMilliseconds));

        return delay > _maxStatusRetryDelay ? _maxStatusRetryDelay : delay;
    }

    private static readonly TimeSpan DefaultNoProgressTimeout = TimeSpan.FromMinutes(10);

    // Elasticsearch's own reindex API default for Source.Size when ReindexBatchSize isn't specified -
    // see https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex.
    private const int DefaultElasticsearchBatchSize = 1000;

    // Elasticsearch pauses roughly batchSize/requestsPerSecond between batches to honor the throttle. This
    // multiplier gives that pause headroom (write time, network latency) before treating it as a stall.
    private const int NoProgressTimeoutSafetyMultiplier = 3;

    /// <summary>
    /// Computes how long to wait for progress before treating a reindex as stalled and abandoning it.
    /// Defaults to 10 minutes. When <see cref="ReindexWorkItem.ReindexRequestsPerSecond"/> throttles the
    /// reindex, Elasticsearch pauses between batches to honor that rate, and the pause can exceed the
    /// default timeout for a low configured rate relative to the batch size. In that case the timeout is
    /// extended (with a safety margin) so a healthy, intentionally throttled reindex isn't mistaken for a
    /// stalled one and cancelled. The result is clamped to <see cref="TimeSpan.MaxValue"/> instead of
    /// overflowing for extreme (but otherwise valid) batch size/throttle combinations, such as an unbounded
    /// <see cref="ReindexWorkItem.ReindexBatchSize"/> paired with a very low
    /// <see cref="ReindexWorkItem.ReindexRequestsPerSecond"/>.
    /// </summary>
    internal static TimeSpan GetNoProgressTimeout(ReindexWorkItem workItem)
    {
        if (workItem.ReindexRequestsPerSecond is not > 0)
            return DefaultNoProgressTimeout;

        int effectiveBatchSize = workItem.ReindexBatchSize is > 0 ? workItem.ReindexBatchSize.Value : DefaultElasticsearchBatchSize;

        // Computed entirely in double (seconds) space and clamped before constructing a TimeSpan - an
        // extreme batch size/throttle combination (e.g. a very large ReindexBatchSize with a tiny
        // ReindexRequestsPerSecond) can otherwise overflow TimeSpan's ~29,000 year range and throw.
        double throttledTimeoutSeconds = effectiveBatchSize / (double)workItem.ReindexRequestsPerSecond.Value * NoProgressTimeoutSafetyMultiplier;
        if (throttledTimeoutSeconds >= TimeSpan.MaxValue.TotalSeconds)
            return TimeSpan.MaxValue;

        var throttledTimeout = TimeSpan.FromSeconds(throttledTimeoutSeconds);
        return throttledTimeout > DefaultNoProgressTimeout ? throttledTimeout : DefaultNoProgressTimeout;
    }

    private record ReindexResult
    {
        public long Total { get; init; }
        public long Completed { get; init; }

        /// <summary>Documents this pass wrote that did not exist in the destination.</summary>
        public long Created { get; init; }

        /// <summary>
        /// Documents this pass overwrote in the destination. Together with <see cref="Created"/> this is what
        /// convergence is measured on: a pass that creates and updates nothing found nothing left to copy.
        /// </summary>
        public long Updated { get; init; }

        public long Deleted { get; init; }
        public long Noops { get; init; }
        public long Failures { get; init; }
        public ReindexOutcome Outcome { get; init; }

        /// <summary>Why the copy did not complete, for the exception the caller receives.</summary>
        public string? FailureReason { get; init; }
    }

    /// <summary>
    /// Why a copy pass stopped. Replaces a single "succeeded" flag, which conflated "never started",
    /// "gave up waiting" and "copied some documents but not all" into one indistinguishable false.
    /// </summary>
    private enum ReindexOutcome
    {
        /// <summary>Elasticsearch reported the copy task finished and no document failed to copy.</summary>
        Completed,

        /// <summary>The copy task was never created, so nothing was copied.</summary>
        NotStarted,

        /// <summary>Waiting was given up on: the task stalled, or its status could not be read.</summary>
        Abandoned,

        /// <summary>The copy ran but documents failed to copy, or the task itself reported an error.</summary>
        Failed
    }

    internal record TaskWithReindexResponse
    {
        [JsonPropertyName("response")]
        public TaskReindexResult? Response { get; init; }

        [JsonPropertyName("error")]
        public TaskReindexError? Error { get; init; }
    }

    internal record TaskReindexError
    {
        [JsonPropertyName("type")]
        public string? Type { get; init; }

        [JsonPropertyName("reason")]
        public string? Reason { get; init; }

        [JsonPropertyName("script_stack")]
        public List<string>? ScriptStack { get; init; }

        [JsonPropertyName("caused_by")]
        public TaskCause? CausedBy { get; init; }
    }

    internal record TaskCause
    {
        [JsonPropertyName("type")]
        public string? Type { get; init; }

        [JsonPropertyName("reason")]
        public string? Reason { get; init; }
    }

    /// <summary>
    /// The reindex sub-response of a task status. Every member is mapped explicitly because Elasticsearch
    /// names these fields in snake_case while the configured serializer only matches case-insensitively -
    /// which does not bridge an underscore. A silently unbound counter here is not a cosmetic problem: it
    /// feeds the completeness check, so <c>version_conflicts</c> failing to bind made a healthy reindex look
    /// like it had left documents unaccounted for.
    /// </summary>
    internal record TaskReindexResult
    {
        [JsonPropertyName("total")]
        public long Total { get; init; }

        [JsonPropertyName("created")]
        public long Created { get; init; }

        [JsonPropertyName("updated")]
        public long Updated { get; init; }

        [JsonPropertyName("noops")]
        public long Noops { get; init; }

        [JsonPropertyName("deleted")]
        public long Deleted { get; init; }

        [JsonPropertyName("timed_out")]
        public bool TimedOut { get; init; }

        [JsonPropertyName("version_conflicts")]
        public long VersionConflicts { get; init; }

        [JsonPropertyName("failures")]
        public IReadOnlyCollection<BulkIndexByScrollFailure>? Failures { get; init; }
    }

    private record TaskStatusValues
    {
        private static readonly TaskStatusValues _empty = new();

        public long Total { get; init; }
        public long Created { get; init; }
        public long Updated { get; init; }
        public long Noops { get; init; }
        public long VersionConflicts { get; init; }
        public long Deleted { get; init; }

        /// <summary>Documents the copy actually changed. Drives reported progress.</summary>
        public long Converged => Created + Updated + Noops + Deleted;

        /// <summary>
        /// Documents the copy examined, including ones rejected as version conflicts. Drives the stall
        /// watchdog: a replay over a destination that already holds newer documents makes genuine progress
        /// while changing nothing, so conflicts must count here or healthy work reads as a stall.
        /// </summary>
        public long Examined => Converged + VersionConflicts;

        /// <summary>
        /// Reads the counters out of the task status, which is typed <c>object?</c> and arrives as either a
        /// <see cref="JsonElement"/> or an <see cref="IDictionary{TKey, TValue}"/> depending on serializer
        /// config. Unrecognized shapes yield zeroed counters so callers never have to null-check.
        /// </summary>
        public static TaskStatusValues From(object? status, ILogger logger)
        {
            Func<string, long>? read = status switch
            {
                JsonElement json => name => json.TryGetProperty(name, out var value) ? value.GetInt64() : 0,
                IDictionary<string, object> dict => name => dict.TryGetValue(name, out var value) ? Convert.ToInt64(value) : 0,
                _ => null
            };

            if (read is null)
            {
                if (status is not null)
                    logger.LogWarning("Unexpected task status type {StatusType}: {Status}", status.GetType().Name, status);

                return _empty;
            }

            return new TaskStatusValues
            {
                Total = read("total"),
                Created = read("created"),
                Updated = read("updated"),
                Noops = read("noops"),
                Deleted = read("deleted"),
                VersionConflicts = read("version_conflicts")
            };
        }
    }

    /// <summary>
    /// A per-document copy failure from a reindex task's <c>failures</c> array. Members are mapped explicitly
    /// for the same reason as <see cref="TaskReindexResult"/>: the configured serializer matches only
    /// case-insensitively, so anything Elasticsearch names in snake_case must be spelled out.
    /// </summary>
    internal record BulkIndexByScrollFailure
    {
        [JsonPropertyName("cause")]
        public Error? Cause { get; init; }

        [JsonPropertyName("id")]
        public string? Id { get; init; }

        [JsonPropertyName("index")]
        public string? Index { get; init; }

        [JsonPropertyName("status")]
        public int Status { get; init; }

        [JsonPropertyName("type")]
        public string? Type { get; init; }
    }
}
