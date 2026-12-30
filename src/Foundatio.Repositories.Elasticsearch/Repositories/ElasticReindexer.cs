using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Search;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Clients.Elasticsearch.Tasks;
using Elastic.Transport;
using Elastic.Transport.Products.Elasticsearch;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Utility;
using Foundatio.Resilience;
using Foundatio.Serializer;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch;

public class ElasticReindexer
{
    private readonly ElasticsearchClient _client;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    private readonly IResiliencePolicy _resiliencePolicy;
    private const string ID_FIELD = "id";
    private const int MAX_STATUS_FAILS = 10;
    private const int MAX_THROTTLE_RETRIES = 3;
    private const int CHANGES_PAGE_SIZE = 10_000;

    // Not the application's serializer, because its naming policy doesn't have to match the names Elasticsearch uses.
    private static readonly JsonSerializerOptions _taskSerializerOptions = new() { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower };

    /// <summary>
    /// Returns the distributed lock resource name for serializing reindex operations on the given alias.
    /// </summary>
    public static string GetLockName(string alias)
    {
        ArgumentException.ThrowIfNullOrEmpty(alias);

        return String.Concat("reindex:", alias);
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, ILogger? logger = null) : this(client, serializer, TimeProvider.System, logger)
    {
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, TimeProvider timeProvider, ILogger? logger = null) : this(client, serializer, timeProvider ?? TimeProvider.System, new ResiliencePolicyProvider(), logger ?? NullLogger.Instance)
    {
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, TimeProvider timeProvider, IResiliencePolicyProvider resiliencePolicyProvider, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        _client = client;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _resiliencePolicyProvider = resiliencePolicyProvider ?? new ResiliencePolicyProvider();
        _logger = logger ?? NullLogger.Instance;

        _resiliencePolicy = _resiliencePolicyProvider.GetPolicy<ElasticReindexer>(fallback => fallback.WithMaxAttempts(5).WithDelay(TimeSpan.FromSeconds(10)), _logger, _timeProvider);
    }

    /// <summary>
    /// Copies <see cref="ReindexWorkItem.OldIndex"/> to <see cref="ReindexWorkItem.NewIndex"/>, which has to exist, moves the
    /// aliases to the new index and, when <see cref="ReindexWorkItem.DeleteOld"/> is set, deletes the old index.
    /// </summary>
    /// <remarks>
    /// The aliases only move after every document was copied, or every document changed since <see cref="ReindexWorkItem.StartUtc"/>
    /// if it is set. While the last changes are copied and the aliases move, Elasticsearch refuses writes to the old index with the
    /// status 403. The old index is kept and a warning is logged if the new one holds more documents, the script skipped some, or a
    /// start time is set. It still refuses writes then, because they would be missing from the new index. An exception thrown by
    /// <paramref name="progressCallbackAsync"/> stops the reindex. If Elasticsearch rejects a pass only because of load, it is repeated
    /// up to 3 times, but not while writes are refused or when the aliases already point to the new index.
    /// </remarks>
    /// <exception cref="ReindexIncompleteException">
    /// Documents may be missing from the new index. Unless the message says that the aliases have moved or may have moved, they still point to the
    /// old index and the reindex can be run again.
    /// </exception>
    public async Task ReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task>? progressCallbackAsync = null)
    {
        ArgumentNullException.ThrowIfNull(workItem);

        if (String.IsNullOrEmpty(workItem.OldIndex))
            throw new ArgumentNullException(nameof(workItem.OldIndex));

        if (String.IsNullOrEmpty(workItem.NewIndex))
            throw new ArgumentNullException(nameof(workItem.NewIndex));

        if (workItem.ReindexBatchSize is <= 0)
            throw new ArgumentOutOfRangeException(nameof(workItem.ReindexBatchSize), workItem.ReindexBatchSize, "Must be greater than zero when specified.");

        // Checked explicitly (rather than a `float.NaN` constant pattern) so the intent - and the fact
        // that infinities are rejected alongside NaN - is obvious without knowing pattern-matching's
        // NaN semantics. `<= 0` alone wouldn't catch +Infinity, since +Infinity > 0.
        if (workItem.ReindexRequestsPerSecond is float requestsPerSecond && (requestsPerSecond <= 0 || float.IsNaN(requestsPerSecond) || float.IsInfinity(requestsPerSecond)))
            throw new ArgumentOutOfRangeException(nameof(workItem.ReindexRequestsPerSecond), workItem.ReindexRequestsPerSecond, "Must be a positive, finite number when specified.");

        if (progressCallbackAsync == null)
        {
            progressCallbackAsync = (progress, message) =>
            {
                _logger.LogInformation("Reindex Progress {Progress:F1}%: {Message}", progress, message);
                return Task.CompletedTask;
            };
        }

        using var _ = _logger.BeginScope(new Dictionary<string, object>
        {
            [nameof(workItem.OldIndex)] = workItem.OldIndex,
            [nameof(workItem.NewIndex)] = workItem.NewIndex,
            [nameof(workItem.Alias)] = workItem.Alias
        });

        _logger.LogInformation("Received reindex work item for {OldIndex} -> {NewIndex}", workItem.OldIndex, workItem.NewIndex);
        bool oldIndexHadAlias = !String.IsNullOrEmpty(workItem.Alias) && (await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext()).ContainsKey(workItem.Alias);
        bool isNewIndexInUse = await HasAliasMovedAsync(workItem).AnyContext();

        // With a start time the caller asks for the changes since then, which can also be copied after the alias has moved.
        if (isNewIndexInUse && !workItem.StartUtc.HasValue)
        {
            await EnsureAlreadyReindexedAsync(workItem).AnyContext();
            await progressCallbackAsync(100, "Reindex already complete").AnyContext();
            return;
        }

        if (!await IndexExistsAsync(workItem, workItem.NewIndex).AnyContext())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "the new index does not exist. Create it with its mappings first, because Elasticsearch would guess them from the documents");

        if (!isNewIndexInUse && await RefusesWritesAsync(workItem).AnyContext())
        {
            _logger.LogWarning("Allowing writes to {OldIndex} again, which an earlier reindex to {NewIndex} may have blocked before it was interrupted", workItem.OldIndex, workItem.NewIndex);
            await AllowWritesAsync(workItem).AnyContext();
        }

        if (workItem is { RequireEmptyIndex: true, StartUtc: null })
            await EnsureNewIndexIsEmptyAsync(workItem).AnyContext();

        var firstPassState = await GetWriteStateAsync(workItem).AnyContext();
        await progressCallbackAsync(0, "Starting reindex...").AnyContext();
        var firstPassQuery = workItem.StartUtc.HasValue ? CreateRangeQuery(workItem.TimestampField, workItem.StartUtc.Value) : null;
        var firstPassResult = await RepeatWhileThrottledAsync(workItem, progressCallbackAsync, new ReindexPass(0, 85, CanRepeat: !isNewIndexInUse),
            pass => InternalReindexAsync(workItem, progressCallbackAsync, pass, firstPassQuery)).AnyContext();

        // Catch up before moving the aliases so that the new index isn't missing the writes made during the first pass.
        var (catchUpState, catchUpSkippedCount) = await RepeatWhileThrottledAsync(workItem, progressCallbackAsync, new ReindexPass(85, 90, CanRepeat: !isNewIndexInUse),
            pass => CatchUpAsync(workItem, progressCallbackAsync, pass, firstPassState)).AnyContext();
        long skippedCount = firstPassResult.Skipped + catchUpSkippedCount;

        await progressCallbackAsync(91, $"Total: {firstPassResult.Total:N0} Completed: {firstPassResult.Completed:N0}").AnyContext();
        await SwitchToNewIndexAsync(workItem, progressCallbackAsync, catchUpState, skippedCount, oldIndexHadAlias, isNewIndexInUse).AnyContext();
        await progressCallbackAsync(100, "Reindex complete").AnyContext();
    }

    /// <summary>
    /// Runs a pass and, if it can be repeated, runs it again when Elasticsearch rejected it only because of load.
    /// </summary>
    private async Task<T> RepeatWhileThrottledAsync<T>(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, ReindexPass pass, Func<ReindexPass, Task<T>> copyAsync)
    {
        string? newIndexId = pass.CanRepeat ? await GetNewIndexIdAsync(workItem).AnyContext() : null;
        for (int retry = 1; pass.CanRepeat && retry <= MAX_THROTTLE_RETRIES; retry++)
        {
            try
            {
                return await copyAsync(pass).AnyContext();
            }
            catch (ReindexThrottledException ex)
            {
                var delay = GetRetryDelay(retry, TimeSpan.FromSeconds(5));
                _logger.LogWarning("Elasticsearch throttled the reindex {OldIndex} -> {NewIndex}, copying again in {Delay} (retry {Retry} of {MaxRetries}): {Reason}",
                    workItem.OldIndex, workItem.NewIndex, delay, retry, MAX_THROTTLE_RETRIES, ex.Message);
                await Task.Delay(delay, _timeProvider).AnyContext();
            }

            // This throws if the lock was lost or the caller wants to stop.
            await progressCallbackAsync(pass.StartProgress, "Copying again because Elasticsearch was overloaded").AnyContext();

            // A reindex that doesn't share a lock with this one finds no task to cancel during the wait, so it can't stop this one.
            if (await _resiliencePolicy.ExecuteAsync(async _ => await HasAliasMovedAsync(workItem).AnyContext()).AnyContext())
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "the aliases have moved while this reindex waited to copy again. Another reindex may have moved them");

            // Copying everything again would hide this from the check of the document counts.
            if (!String.Equals(await GetNewIndexIdAsync(workItem).AnyContext(), newIndexId))
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "the new index was deleted during the copy and created again. Delete it again, because Elasticsearch may have created it without its mappings");
        }

        return await copyAsync(pass with { CanRepeat = false }).AnyContext();
    }

    /// <summary>
    /// Copies what changed in the old index since the first pass began. Returns how far the old index had been written when the
    /// changes were looked up, and how many documents the script skipped. A repeated catch-up looks the changes up again, so that
    /// less is left to copy while the old index refuses writes.
    /// </summary>
    private async Task<(WriteState State, long SkippedCount)> CatchUpAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, ReindexPass pass, WriteState firstPassState)
    {
        var catchUpState = await GetWriteStateAsync(workItem).AnyContext();
        long skippedCount = await CopyChangesAsync(workItem, progressCallbackAsync, pass, firstPassState, catchUpState).AnyContext();
        return (catchUpState, skippedCount);
    }

    /// <summary>
    /// Copies the last changes and moves the aliases while the old index refuses writes, so that nothing can change in between.
    /// Then deletes the old index, if requested and everything in it was copied.
    /// </summary>
    private async Task SwitchToNewIndexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, WriteState catchUpState, long skippedCount, bool oldIndexHadAlias, bool isNewIndexInUse)
    {
        long? oldCount, newCount;
        IReadOnlyCollection<string> aliases;

        // The reindex that moved the aliases may have left the block.
        if (!isNewIndexInUse || !await RefusesWritesAsync(workItem).AnyContext())
            await BlockWritesAsync(workItem).AnyContext();

        try
        {
            // This copy isn't throttled, because the application can't write until it is done.
            var blockedState = await GetWriteStateAsync(workItem).AnyContext();
            skippedCount += await CopyChangesAsync(workItem with { ReindexRequestsPerSecond = null }, progressCallbackAsync, new ReindexPass(92, 96), catchUpState, blockedState).AnyContext();

            await _resiliencePolicy.ExecuteAsync(async _ => await RefreshAsync(workItem, workItem.OldIndex).AnyContext()).AnyContext();
            await _resiliencePolicy.ExecuteAsync(async _ => await RefreshAsync(workItem, workItem.NewIndex).AnyContext()).AnyContext();
            oldCount = await CountAsync(workItem, workItem.OldIndex).AnyContext();
            newCount = await CountAsync(workItem, workItem.NewIndex).AnyContext();

            // A reindex that doesn't share a lock with this one may have removed the block, and set it again, so that later writes were not copied.
            if (!await RefusesWritesAsync(workItem).AnyContext() || !(await GetWriteStateAsync(workItem).AnyContext()).HasSameWritesAs(blockedState))
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"writes to {workItem.OldIndex} were allowed again too early. Another reindex may be running");

            if (!workItem.StartUtc.HasValue && newCount + skippedCount < oldCount)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"only {newCount:N0} of {oldCount:N0} documents are in the new index, and the script skipped {skippedCount:N0}. Check if documents replace each other because they get the same id. If the new index was deleted during the copy, delete it again, because Elasticsearch created it without its mappings");

            aliases = await MoveAliasesAsync(workItem, oldIndexHadAlias).AnyContext();
        }
        catch (Exception ex) when (!isNewIndexInUse && ex is not ReindexIncompleteException { MayHaveMovedAliases: true })
        {
            await AllowWritesAsync(workItem).AnyContext();
            throw;
        }

        // Once the aliases have moved, or may have moved, the old index keeps refusing writes, because they would be missing from the new index.
        await StopOtherReindexesAsync(workItem).AnyContext();

        // With a start time not everything is copied, or the new index is already in use and also holds other documents.
        bool isDeleted = false;
        if (oldCount is null || oldCount != newCount || skippedCount > 0 || workItem.StartUtc.HasValue)
            _logger.LogWarning("Keeping old index {OldIndex}, which refuses writes from now on, after reindexing to {NewIndex} because they may not hold the same documents. Old Docs: {OldCount}, New Docs: {NewCount}, Skipped by the script: {SkippedCount}, Only copied changes since: {StartUtc}",
                workItem.OldIndex, workItem.NewIndex, oldCount, newCount, skippedCount, workItem.StartUtc);
        else if (workItem.DeleteOld)
            isDeleted = await DeleteOldIndexAsync(workItem).AnyContext();
        else
            _logger.LogInformation("Keeping old index {OldIndex}, which refuses writes from now on, after reindexing to {NewIndex}", workItem.OldIndex, workItem.NewIndex);

        await progressCallbackAsync(97, $"Old Docs: {oldCount} New Docs: {newCount}").AnyContext();
        if (aliases.Count > 0)
            await progressCallbackAsync(98, $"Updated aliases: {String.Join(", ", aliases)} Remove: {workItem.OldIndex} Add: {workItem.NewIndex}").AnyContext();
        if (isDeleted)
            await progressCallbackAsync(99, $"Deleted index: {workItem.OldIndex}").AnyContext();
    }

    /// <summary>
    /// Makes the old index refuse writes. Writes that Elasticsearch accepted before have finished when this returns.
    /// </summary>
    private async Task BlockWritesAsync(ReindexWorkItem workItem)
    {
        bool mayHaveBlocked = false;
        await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            AddBlockResponse response;
            try
            {
                response = await _client.Indices.AddBlockAsync(workItem.OldIndex, IndicesBlockOptions.Write, d => d.RequestConfiguration(c => c.ForceNode(SelectNode())), ct).AnyContext();
            }
            catch (Exception)
            {
                // The block may have been applied, for example if the client can't read the response.
                mayHaveBlocked = true;
                await AllowWritesAsync(workItem).AnyContext();
                throw;
            }

            _logger.LogRequest(response);
            if (response is { IsValidResponse: true, ShardsAcknowledged: true })
                return;

            // Elasticsearch lists no index if it is already blocked, and doesn't wait for writes in progress. Allowing writes now could make another reindex
            // lose them, unless the block is from an earlier attempt that Elasticsearch only carried out after writes were allowed again.
            if (!mayHaveBlocked && response is { IsValidResponse: true, Indices.Count: 0 })
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"writes to {workItem.OldIndex} are already blocked. If no other reindex is running, set index.blocks.write to false in its settings");

            mayHaveBlocked = true;
            await AllowWritesAsync(workItem).AnyContext();

            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not block writes to {workItem.OldIndex}"), response.OriginalException());
        }).AnyContext();
    }

    /// <summary>
    /// Makes the old index accept writes again, unless it doesn't exist anymore. Failures are logged but not propagated.
    /// </summary>
    private async Task AllowWritesAsync(ReindexWorkItem workItem)
    {
        try
        {
            await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                var response = await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(workItem.OldIndex, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), ct).AnyContext();
                _logger.LogRequest(response);
                if (!IsSuccessful(response) && response.ElasticsearchServerError is not { Status: 404 })
                    throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not allow writes to {workItem.OldIndex}"), response.OriginalException());
            }).AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "{OldIndex} still refuses writes. Set index.blocks.write to false in its settings to allow them again: {Message}", workItem.OldIndex, ex.Message);
        }
    }

    private async Task<bool> RefusesWritesAsync(ReindexWorkItem workItem)
    {
        var settings = await _resiliencePolicy.ExecuteAsync(async _ => await GetIndexSettingsAsync(workItem, workItem.OldIndex).AnyContext()).AnyContext();
        return settings.Blocks?.Write is true;
    }

    /// <summary>
    /// Copies the documents that changed in the old index between the two states and returns how many of them the script skipped.
    /// Unlike timestamps and ids, sequence numbers also reveal late writes and updates, but not deletes.
    /// </summary>
    private async Task<long> CopyChangesAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, ReindexPass pass, WriteState before, WriteState after)
    {
        long skippedCount = 0;
        foreach (int shard in after.GetShardsChangedSince(before))
        {
            long copiedSequenceNumber = before.Shards[shard].GlobalCheckpoint;
            while (copiedSequenceNumber < after.Shards[shard].MaxSequenceNumber)
            {
                var changes = await GetChangesAsync(workItem, shard, copiedSequenceNumber).AnyContext();
                if (changes.Count is 0)
                    break;

                var query = new IdsQuery { Values = new Elastic.Clients.Elasticsearch.Ids(changes.Select(c => c.Id)) };
                var result = await InternalReindexAsync(workItem, progressCallbackAsync, pass, query).AnyContext();
                skippedCount += result.Skipped;
                copiedSequenceNumber = changes.Last().SeqNo!.Value;
            }
        }

        return skippedCount;
    }

    /// <summary>
    /// Returns the next documents of a shard that were written after the sequence number. Every shard has its own sequence
    /// numbers, and a reindex can't be limited to one shard.
    /// </summary>
    private async Task<IReadOnlyCollection<Hit<object>>> GetChangesAsync(ReindexWorkItem workItem, int shard, long sequenceNumber)
    {
        return await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var settings = await GetIndexSettingsAsync(workItem, workItem.OldIndex).AnyContext();

            // A search only sees refreshed documents.
            await RefreshAsync(workItem, workItem.OldIndex).AnyContext();

            var response = await _client.SearchAsync<object>(d => d
                .Indices(workItem.OldIndex)
                .Preference($"_shards:{shard}")
                .Query(new NumberRangeQuery("_seq_no") { Gt = sequenceNumber })
                .Sort(s => s.Field("_seq_no", f => f.Order(SortOrder.Asc)))
                .Source(false)
                .SeqNoPrimaryTerm()
                .Size(Math.Min(settings.MaxResultWindow ?? CHANGES_PAGE_SIZE, CHANGES_PAGE_SIZE)), ct).AnyContext();
            _logger.LogRequest(response);
            if (!IsSuccessful(response) || response.TimedOut || response.Shards.Failed > 0)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not read which documents of the old index changed"), response.OriginalException());

            return response.Hits;
        }).AnyContext();
    }

    private async Task<bool> DeleteOldIndexAsync(ReindexWorkItem workItem)
    {
        var response = await _client.Indices.DeleteAsync(Indices.Index(workItem.OldIndex)).AnyContext();
        bool isDeleted = IsSuccessful(response);
        if (isDeleted)
            _logger.LogRequest(response);
        else
            _logger.LogErrorRequest(response, "Failed to delete old index {OldIndex}, which still refuses writes", workItem.OldIndex);

        return isDeleted;
    }

    private async Task<TaskReindexResult> InternalReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, ReindexPass pass, Query? query)
    {
        var taskId = await StartReindexTaskAsync(workItem, query).AnyContext();
        _logger.LogInformation("Reindex Task Id: {ReindexTaskId}", taskId.FullyQualifiedId);

        TaskWithReindexResponse task;
        try
        {
            task = await WaitForReindexTaskAsync(workItem, taskId, progressCallbackAsync, pass.StartProgress, pass.EndProgress).AnyContext();
        }
        catch (Exception)
        {
            await TryCancelTaskAsync(taskId, workItem.OldIndex, workItem.NewIndex).AnyContext();
            throw;
        }

        if (pass.CanRepeat && IsThrottled(task))
            throw new ReindexThrottledException(task.Error?.Reason ?? task.Response?.Failures?.First().Message);

        if (task.Error is not null)
        {
            // If a shard can't be read, the error only says that some shards failed.
            string? cause = (task.Error.CausedBy ?? task.Error.FailedShards?.FirstOrDefault()?.Reason)?.Reason;
            _logger.LogError("Error reindex: {Type}, {Reason}, Cause: {CausedBy} Stack: {Stack}", task.Error.Type, task.Error.Reason, cause, String.Join("\r\n", task.Error.ScriptStack ?? []));
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"{task.Error.Type}: {task.Error.Reason} {cause}".TrimEnd() + GetOverloadAdvice(task));
        }

        if (task.Response is null)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "Elasticsearch did not return the result of the reindex task");

        if (task.Response.Failures is { Count: > 0 } failures)
        {
            try
            {
                await RecordFailuresAsync(workItem, failures).AnyContext();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error recording the documents that could not be copied to {NewIndex}: {Message}", workItem.NewIndex, ex.Message);
            }

            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"{failures.Count:N0} failure(s) while copying documents, see the log and {workItem.NewIndex}-error. First failure: {failures.First().Message}{GetOverloadAdvice(task)}");
        }

        // A canceled or timed out task also completes, without reporting an error.
        if (task.Response.Canceled is not null || task.Response.TimedOut || task.Response.Completed < task.Response.Total)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"only {task.Response.Completed:N0} of {task.Response.Total:N0} documents were processed");

        return task.Response;
    }

    /// <summary>
    /// Returns true if Elasticsearch rejected the reindex only because of load, or because its disk is full.
    /// </summary>
    private static bool IsThrottled(TaskWithReindexResponse task)
    {
        // A bulk or search request that is rejected as a whole fails the task and isn't listed as a failure.
        if (task.Error is { FailedShards: { Count: > 0 } failedShards })
            return failedShards.All(s => IsThrottled(s.Reason?.Type));

        if (task.Error is not null)
            return IsThrottled(task.Error.CausedBy?.Type ?? task.Error.Type);

        return task.Response is { Canceled: null, TimedOut: false, Failures: { Count: > 0 } failures } && failures.All(f => f.Status is 429 or 503);
    }

    private static bool IsThrottled(string? errorType) => errorType is "es_rejected_execution_exception" or "circuit_breaking_exception";

    /// <summary>
    /// Returns how to reduce the load if Elasticsearch rejected requests of the copy because of it, otherwise an empty string.
    /// </summary>
    private static string GetOverloadAdvice(TaskWithReindexResponse task)
    {
        // A bulk or search request that is rejected as a whole fails the task and isn't listed as a failure.
        string?[] errorTypes = [task.Error?.Type, task.Error?.CausedBy?.Type, task.Error?.FailedShards?.FirstOrDefault()?.Reason?.Type];
        bool isOverloaded = errorTypes.Any(t => IsThrottled(t)) || task.Response?.Failures?.Any(f => f.Status is 429) is true;
        return isOverloaded ? $". If Elasticsearch is overloaded, use a lower {nameof(ReindexWorkItem.ReindexBatchSize)} or {nameof(ReindexWorkItem.ReindexRequestsPerSecond)}" : String.Empty;
    }

    /// <summary>
    /// Starts a copy. This is only tried again if Elasticsearch refused the request or never received it. Without a clear answer the
    /// copy may already have finished, and another one would replace documents that were changed in the new index since.
    /// </summary>
    private async Task<TaskId> StartReindexTaskAsync(ReindexWorkItem workItem, Query? query)
    {
        ReindexIncompleteException? failure = null;
        var taskId = await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            await CancelRunningReindexTasksAsync(workItem).AnyContext();

            // A reindex only sees refreshed documents.
            await RefreshAsync(workItem, workItem.OldIndex).AnyContext();

            ReindexResponse response;
            try
            {
                response = await SendReindexRequestAsync(workItem, query, ct).AnyContext();
            }
            catch (Exception ex)
            {
                failure = new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"Elasticsearch did not confirm that the reindex started. {ex.Message}", ex);
                return null;
            }

            if (response.Task is not null)
                return response.Task;

            failure = new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("Elasticsearch did not confirm that the reindex started"), response.OriginalException());
            bool isNotSent = response.OriginalException() is TransportException { FailureReason: PipelineFailure.PingFailure } or HttpRequestException { HttpRequestError: HttpRequestError.ConnectionError };
            if (isNotSent || response.ElasticsearchServerError?.Status is 429 or 503)
                throw failure;

            return null;
        }).AnyContext();

        return taskId ?? throw failure!;
    }

    private async Task<ReindexResponse> SendReindexRequestAsync(ReindexWorkItem workItem, Query? query, CancellationToken cancellationToken)
    {
        var response = await _client.ReindexAsync(d =>
        {
            d.Source(src =>
            {
                src.Indices(workItem.OldIndex);
                if (query is not null)
                    src.Query(query);
                if (workItem.ReindexBatchSize.HasValue)
                    src.Size(workItem.ReindexBatchSize.Value);
            });
            d.Dest(dest => dest.Index(workItem.NewIndex));
            d.Conflicts(Conflicts.Proceed);
            d.WaitForCompletion(false);

            d.RequestConfiguration(c => c.ForceNode(SelectNode()));

            if (workItem.ReindexRequestsPerSecond.HasValue)
                d.RequestsPerSecond(workItem.ReindexRequestsPerSecond.Value);

            if (!String.IsNullOrWhiteSpace(workItem.Script))
                d.Script(new Script { Source = workItem.Script });
        }, cancellationToken).AnyContext();

        if (response.Task is null)
            _logger.LogErrorRequest(response, "Reindex failed to start");
        else
            _logger.LogRequest(response);

        return response;
    }

    /// <summary>
    /// Returns the node for a request that must only be sent once. Without an answer the client would otherwise send it again to
    /// another node. It ignores MaxRetries here.
    /// </summary>
    private Uri SelectNode()
    {
        var settings = _client.ElasticsearchClientSettings;
        return settings.NodePool.CreateView().First(settings.NodePredicate ?? settings.ProductRegistration.NodePredicate).Uri;
    }

    private async Task<TaskWithReindexResponse> WaitForReindexTaskAsync(ReindexWorkItem workItem, TaskId taskId, Func<int, string?, Task> progressCallbackAsync, int startProgress, int endProgress)
    {
        // Document failures and the task result are only available from the raw response.
        var request = new GetTasksRequest(taskId.FullyQualifiedId) { RequestConfiguration = new RequestConfiguration { DisableDirectStreaming = true } };
        int statusGetFails = 0;
        long lastProgress = 0;
        var noProgressTimeout = GetNoProgressTimeout(workItem);
        var sw = Stopwatch.StartNew();
        while (true)
        {
            var response = await _client.Tasks.GetAsync(request).AnyContext();
            var task = IsSuccessful(response) ? JsonSerializer.Deserialize<TaskWithReindexResponse>(response.ApiCallDetails.ResponseBodyInBytes, _taskSerializerOptions) : null;
            if (task is null)
            {
                _logger.LogErrorRequest(response, "Error getting task status while reindexing: {OldIndex} -> {NewIndex}", workItem.OldIndex, workItem.NewIndex);
                statusGetFails++;

                if (statusGetFails > MAX_STATUS_FAILS)
                    throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"the status of task {taskId.FullyQualifiedId} could not be read {statusGetFails} times in a row", response.OriginalException());

                // Back off before retrying so a struggling cluster (e.g. rejecting requests due to
                // indexing pressure) isn't hammered with an immediate retry.
                await Task.Delay(GetStatusRetryDelay(statusGetFails), _timeProvider).AnyContext();
                continue;
            }

            _logger.LogRequest(response);
            statusGetFails = 0;

            var status = task.Response ?? task.Task?.Status ?? new TaskReindexResult();

            // restart the stop watch if there was progress made
            if (status.Completed > lastProgress)
                sw.Restart();
            lastProgress = status.Completed;

            string message = $"[{workItem.NewIndex}] Total: {status.Total:N0} Completed: {status.Completed:N0} VersionConflicts: {status.VersionConflicts:N0}";
            await progressCallbackAsync(CalculateProgress(status.Total, status.Completed, startProgress, endProgress), message).AnyContext();

            if (task.Completed)
                return task;

            // waited longer than noProgressTimeout (extended beyond the 10 minute default when
            // ReindexRequestsPerSecond makes Elasticsearch's own inter-batch pause longer than that) with
            // no progress made
            if (sw.Elapsed > noProgressTimeout)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"task {taskId.FullyQualifiedId} made no progress for {noProgressTimeout}");

            var timeToWait = status.Total switch
            {
                < 100 => TimeSpan.FromMilliseconds(100),
                < 100000 => TimeSpan.FromSeconds(1),
                _ => TimeSpan.FromSeconds(10)
            };
            await Task.Delay(timeToWait, _timeProvider).AnyContext();
        }
    }

    /// <summary>
    /// Throws if the new index holds documents. Copies that still run are canceled first, because they could add some after the check.
    /// </summary>
    private async Task EnsureNewIndexIsEmptyAsync(ReindexWorkItem workItem)
    {
        await _resiliencePolicy.ExecuteAsync(async _ => await CancelRunningReindexTasksAsync(workItem).AnyContext()).AnyContext();
        await _resiliencePolicy.ExecuteAsync(async _ => await RefreshAsync(workItem, workItem.NewIndex).AnyContext()).AnyContext();

        long? count = await CountAsync(workItem, workItem.NewIndex).AnyContext();
        if (count is 0)
            return;

        string reason = count.HasValue
            ? $"the new index already holds {count:N0} documents, probably from a reindex that was interrupted. Delete {workItem.NewIndex} and run the reindex again"
            : "could not check if the new index is empty";
        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, reason);
    }

    /// <summary>
    /// Stops every reindex that still writes to the new index, because it would overwrite newer documents with older ones.
    /// Elasticsearch keeps running a reindex task when the process that started it stops or never receives the task id.
    /// </summary>
    private async Task CancelRunningReindexTasksAsync(ReindexWorkItem workItem)
    {
        var taskIds = await GetRunningReindexTasksAsync(workItem).AnyContext();
        if (taskIds.Count is 0)
            return;

        foreach (var taskId in taskIds)
        {
            _logger.LogWarning("Canceling reindex task {ReindexTaskId} because it still writes to {NewIndex}", taskId.FullyQualifiedId, workItem.NewIndex);
            await TryCancelTaskAsync(taskId, workItem.OldIndex, workItem.NewIndex).AnyContext();
        }

        if ((await GetRunningReindexTasksAsync(workItem).AnyContext()).Count > 0)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "another reindex task still writes to the new index and could not be canceled");
    }

    /// <summary>
    /// Cancels the copies of reindexes that don't share a lock with this one. The new index is in use now, so they would replace newer documents.
    /// </summary>
    private async Task StopOtherReindexesAsync(ReindexWorkItem workItem)
    {
        try
        {
            await _resiliencePolicy.ExecuteAsync(async _ => await CancelRunningReindexTasksAsync(workItem).AnyContext()).AnyContext();
        }
        catch (Exception ex)
        {
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"the aliases have moved and everything was copied, but another reindex may still replace newer documents. {ex.Message}", ex);
        }
    }

    private async Task<List<TaskId>> GetRunningReindexTasksAsync(ReindexWorkItem workItem)
    {
        var response = await _client.Tasks.ListAsync(t => t.Actions("*reindex").Detailed()).AnyContext();
        _logger.LogRequest(response);
        if (!IsSuccessful(response) || response.NodeFailures is { Count: > 0 } || response.TaskFailures is { Count: > 0 })
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not check for other running reindex tasks"), response.OriginalException());

        // The destination is only available as part of the description, e.g. "reindex from [employees-v1] to [employees-v2]".
        string destination = $" to [{workItem.NewIndex}]";
        return response.Nodes?.Values
            .SelectMany(n => n.Tasks)
            .Where(t => t.Value.Description?.Contains(destination, StringComparison.Ordinal) is true)
            .Select(t => t.Key)
            .ToList() ?? [];
    }

    private async Task RecordFailuresAsync(ReindexWorkItem workItem, IReadOnlyCollection<BulkIndexByScrollFailure> failures)
    {
        foreach (var failure in failures)
            _logger.LogError("Error reindexing document {Index}/{Id}: [{Status}] {Message}", workItem.OldIndex, failure.Id, failure.Status, failure.Message);

        if (!await CreateFailureIndexAsync(workItem).AnyContext())
            return;

        // Failures don't include the routing, so record every document that has the id.
        foreach (var group in failures.Where(f => !String.IsNullOrEmpty(f.Id)).GroupBy(f => f.Id!))
        {
            var response = await _client.SearchAsync<object>(d => d
                .Indices(workItem.OldIndex)
                .Query(q => q.Ids(i => i.Values(new Elastic.Clients.Elasticsearch.Ids(new[] { new Elastic.Clients.Elasticsearch.Id(group.Key) }))))
                .Version()
                .Size(1000)
            ).AnyContext();
            bool isFound = IsSuccessful(response);
            if (isFound)
                _logger.LogRequest(response);
            else
                _logger.LogErrorRequest(response, "Error getting document {Index}/{Id}", workItem.OldIndex, group.Key);

            if (!isFound || response.Hits.Count is 0)
            {
                await RecordFailureAsync(workItem, group.First(), null).AnyContext();
                continue;
            }

            foreach (var hit in response.Hits)
                await RecordFailureAsync(workItem, group.First(), hit).AnyContext();
        }
    }

    private async Task<bool> CreateFailureIndexAsync(ReindexWorkItem workItem)
    {
        string errorIndex = $"{workItem.NewIndex}-error";
        var existsResponse = await _client.Indices.ExistsAsync(errorIndex).AnyContext();
        _logger.LogRequest(existsResponse);

        if (existsResponse.ApiCallDetails.HasSuccessfulStatusCode && existsResponse.Exists)
            return true;

        if (!existsResponse.ApiCallDetails.HasSuccessfulStatusCode && existsResponse.ApiCallDetails.HttpStatusCode is not 404)
        {
            _logger.LogErrorRequest(existsResponse, "Error checking if error index exists");
            return false;
        }

        var createResponse = await _client.Indices.CreateAsync(errorIndex, d => d.Mappings(md => md.Dynamic(DynamicMapping.False))).AnyContext();
        if (!IsSuccessful(createResponse))
        {
            _logger.LogErrorRequest(createResponse, "Unable to create error index");
            return false;
        }

        _logger.LogRequest(createResponse);
        return true;
    }

    private async Task RecordFailureAsync(ReindexWorkItem workItem, BulkIndexByScrollFailure failure, Hit<object>? hit)
    {
        var errorDocument = new
        {
            failure.Index,
            failure.Id,
            hit?.Version,
            hit?.Routing,
            hit?.Source,
            Cause = new
            {
                Type = failure.Cause?.Type,
                Reason = failure.Cause?.Reason,
                StackTrace = failure.Cause?.StackTrace
            },
            failure.Status,
            Found = hit is not null
        };

        // Let Elasticsearch generate the id, because documents with a different routing can share one.
        string errorIndex = $"{workItem.NewIndex}-error";
        var request = new IndexRequest<object>(errorDocument, errorIndex, null)
        {
            // A buffered request would be logged, including the document.
            RequestConfiguration = new RequestConfiguration { DisableDirectStreaming = false }
        };
        var indexResponse = await _client.IndexAsync(request).AnyContext();
        if (IsSuccessful(indexResponse))
            _logger.LogRequest(indexResponse);
        else
            _logger.LogErrorRequest(indexResponse, "Error indexing document {Index}/{Id}", errorIndex, failure.Id);
    }

    /// <summary>
    /// Attempts to cancel the Elasticsearch server-side reindex task and waits until it has stopped. Best-effort — failures are logged but not propagated.
    /// </summary>
    private async Task TryCancelTaskAsync(TaskId reindexTaskId, string oldIndex, string newIndex)
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var response = await _client.Tasks.CancelAsync(c => c.TaskId(reindexTaskId).WaitForCompletion(), cts.Token).AnyContext();
            if (IsSuccessful(response))
            {
                _logger.LogRequest(response);
                _logger.LogInformation("Cancelled reindex task {ReindexTaskId} for {OldIndex} -> {NewIndex}", reindexTaskId.FullyQualifiedId, oldIndex, newIndex);
            }
            else
            {
                _logger.LogErrorRequest(response, "Failed to cancel reindex task {ReindexTaskId} for {OldIndex} -> {NewIndex}", reindexTaskId.FullyQualifiedId, oldIndex, newIndex);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Exception cancelling reindex task {ReindexTaskId} for {OldIndex} -> {NewIndex}", reindexTaskId.FullyQualifiedId, oldIndex, newIndex);
        }
    }

    private async Task<IReadOnlyCollection<string>> MoveAliasesAsync(ReindexWorkItem workItem, bool oldIndexHadAlias)
    {
        var aliases = await _resiliencePolicy.ExecuteAsync(async _ => await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext()).AnyContext();
        if (!String.IsNullOrEmpty(workItem.Alias) && !aliases.ContainsKey(workItem.Alias))
        {
            if (oldIndexHadAlias)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"{workItem.OldIndex} no longer has the alias {workItem.Alias}. Another reindex may have moved it");

            aliases.Add(workItem.Alias, new JsonObject());
        }

        if (aliases.Count is 0)
            return aliases.Keys;

        var newAliases = await _resiliencePolicy.ExecuteAsync(async _ => await GetIndexAliasesAsync(workItem, workItem.NewIndex).AnyContext()).AnyContext();

        // Build list of actions - each action is either an Add or Remove
        var aliasActions = new JsonArray();

        foreach (var (alias, oldDefinition) in aliases)
        {
            // Remove from old index. must_exist fails the whole update if another process has already moved the alias.
            var remove = new JsonObject { ["index"] = workItem.OldIndex, ["alias"] = alias };
            if (oldIndexHadAlias && String.Equals(alias, workItem.Alias))
                remove["must_exist"] = true;

            aliasActions.Add(new JsonObject { ["remove"] = remove });

            // Add to new index, which keeps its own definition if it already has the alias
            var newDefinition = newAliases.GetValueOrDefault(alias, oldDefinition);
            if (oldDefinition.Count > 0 && !JsonNode.DeepEquals(newDefinition, oldDefinition))
                _logger.LogWarning("Alias {Alias} keeps its definition on {NewIndex}, which replaces the one on {OldIndex}: {OldDefinition}", alias, workItem.NewIndex, workItem.OldIndex, oldDefinition.ToJsonString());

            var definition = newDefinition.DeepClone();
            definition["index"] = workItem.NewIndex;
            definition["alias"] = alias;
            aliasActions.Add(new JsonObject { ["add"] = definition });
        }

        string request = new JsonObject { ["actions"] = aliasActions }.ToJsonString();
        bool mayHaveMoved = false;
        ReindexIncompleteException? failure = null;
        try
        {
            await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                failure = null;
                UpdateAliasesResponse response;
                try
                {
                    response = await _client.Transport.RequestAsync<UpdateAliasesResponse>(Elastic.Transport.HttpMethod.POST, GetRequestPath("_aliases"), PostData.String(request), new RequestConfiguration { ForceNode = SelectNode() }, ct).AnyContext();
                }
                catch (Exception)
                {
                    mayHaveMoved = true;
                    throw;
                }

                if (response.Acknowledged && IsSuccessful(response))
                {
                    _logger.LogRequest(response);
                    return;
                }

                _logger.LogErrorRequest(response, "Error updating aliases during reindex");
                failure = new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not update aliases"), response.OriginalException());

                // Without a clear refusal, the update may have been applied, or may still be applied later.
                int? refusedStatus = response.ApiCallDetails.HttpStatusCode is >= 400 and < 500 and not 408 ? response.ApiCallDetails.HttpStatusCode : null;
                mayHaveMoved |= refusedStatus is null;
                if (mayHaveMoved && await IsAliasUpdateAppliedAsync(workItem, aliases.Keys).AnyContext())
                    failure = null;
                else if (refusedStatus is null or 429)
                    throw failure;
            }).AnyContext();

            if (failure is not null)
                throw failure;
        }
        catch (Exception ex) when (mayHaveMoved)
        {
            string reason = $"the aliases may have moved and {workItem.OldIndex} still refuses writes. If the aliases point to it, run the reindex again to allow them. {ex.Message}";
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, reason, ex) { MayHaveMovedAliases = true };
        }

        return aliases.Keys;
    }

    private async Task<bool> IsAliasUpdateAppliedAsync(ReindexWorkItem workItem, IEnumerable<string> aliases)
    {
        // The new index may have had the aliases before, so they must also be gone from the old index.
        var newAliases = await GetIndexAliasesAsync(workItem, workItem.NewIndex).AnyContext();
        var oldAliases = await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext();
        return aliases.All(a => newAliases.ContainsKey(a) && !oldAliases.ContainsKey(a));
    }

    /// <summary>
    /// Returns true if only the new index has the alias, or if the old index is gone and another index has it. Before the reindex both have it if the new version declares it.
    /// </summary>
    private async Task<bool> HasAliasMovedAsync(ReindexWorkItem workItem)
    {
        if (String.IsNullOrEmpty(workItem.Alias))
            return false;

        var indexes = await GetAliasesAsync(workItem, $"_alias/{Uri.EscapeDataString(workItem.Alias)}").AnyContext();
        if (indexes.ContainsKey(workItem.NewIndex))
            return !indexes.ContainsKey(workItem.OldIndex);

        if (indexes.Count is 0 || (await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext()).Count > 0)
            return false;

        if (await IndexExistsAsync(workItem, workItem.OldIndex).AnyContext())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"alias {workItem.Alias} points to {String.Join(", ", indexes.Select(i => i.Key))}, which is neither the old nor the new index");

        return true;
    }

    /// <summary>
    /// Returns the path as the client builds it for its own requests: without a leading slash, which would drop the path of the node's URL, and with the query string of the client settings.
    /// </summary>
    private string GetRequestPath(string path)
    {
        return new DefaultRequestParameters().CreatePathWithQueryStrings(path, _client.ElasticsearchClientSettings);
    }

    /// <summary>
    /// Returns the alias definitions of the index by alias name.
    /// </summary>
    private async Task<Dictionary<string, JsonObject>> GetIndexAliasesAsync(ReindexWorkItem workItem, string index)
    {
        var indexes = await GetAliasesAsync(workItem, $"{Uri.EscapeDataString(index)}/_alias").AnyContext();
        return indexes[index]?["aliases"] is JsonObject aliases ? aliases.ToDictionary(a => a.Key, a => a.Value!.AsObject()) : [];
    }

    private async Task<JsonObject> GetAliasesAsync(ReindexWorkItem workItem, string path)
    {
        var response = await _client.Transport.GetAsync<IndexAliasesResponse>(GetRequestPath(path)).AnyContext();
        _logger.LogRequest(response);

        if (IsSuccessful(response))
            return response.Indexes ?? [];

        if (response.ElasticsearchServerError is { Status: 404 })
            return [];

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not read aliases"), response.OriginalException());
    }

    /// <summary>
    /// Keeps alias definitions as Elasticsearch returned them. The client's own types change filters, for example by adding the local time zone to dates.
    /// </summary>
    private sealed class IndexAliasesResponse : ElasticsearchResponse
    {
        [JsonExtensionData]
        public JsonObject? Indexes { get; set; }
    }

    private async Task EnsureAlreadyReindexedAsync(ReindexWorkItem workItem)
    {
        if (!await IndexExistsAsync(workItem, workItem.OldIndex).AnyContext())
        {
            _logger.LogInformation("Reindex {OldIndex} -> {NewIndex} has already completed", workItem.OldIndex, workItem.NewIndex);
            return;
        }

        // The block shows that the aliases moved after everything was copied, but not whether the number of documents matched.
        if (workItem.DeleteOld && !await RefusesWritesAsync(workItem).AnyContext())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"alias {workItem.Alias} has already moved, so copying the old index again could overwrite newer documents. Compare both indexes before you delete the old one");

        _logger.LogWarning("Not reindexing {OldIndex} -> {NewIndex} because alias {Alias} has already moved. Compare both indexes before you delete the old one",
            workItem.OldIndex, workItem.NewIndex, workItem.Alias);
    }

    /// <summary>
    /// Returns true if Elasticsearch carried out the request. The client also counts a 404 without an Elasticsearch error as valid, for example one from a gateway.
    /// </summary>
    private static bool IsSuccessful(ElasticsearchResponse response)
    {
        return response.IsValidResponse && response.ApiCallDetails.HttpStatusCode is not 404;
    }

    private async Task<bool> IndexExistsAsync(ReindexWorkItem workItem, string index)
    {
        var response = await _client.Indices.ExistsAsync(index).AnyContext();
        _logger.LogRequest(response);
        if (response.ApiCallDetails.HasSuccessfulStatusCode || response.ApiCallDetails.HttpStatusCode is 404)
            return response.Exists;

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not check if {index} exists"), response.OriginalException());
    }

    /// <summary>
    /// Returns the id that the new index got when it was created. An index that is deleted and created again gets another one.
    /// </summary>
    private async Task<string?> GetNewIndexIdAsync(ReindexWorkItem workItem)
    {
        var settings = await _resiliencePolicy.ExecuteAsync(async _ => await GetIndexSettingsAsync(workItem, workItem.NewIndex).AnyContext()).AnyContext();
        return settings.Uuid;
    }

    private async Task<IndexSettings> GetIndexSettingsAsync(ReindexWorkItem workItem, string index)
    {
        var response = await _client.Indices.GetSettingsAsync(d => d.Indices(index)).AnyContext();
        _logger.LogRequest(response);
        if (IsSuccessful(response) && response.Settings.TryGetValue(index, out var state) && state.Settings?.Index is { } settings)
            return settings;

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not read the settings of {index}"), response.OriginalException());
    }

    private async Task RefreshAsync(ReindexWorkItem workItem, string index)
    {
        var response = await _client.Indices.RefreshAsync(Indices.Index(index)).AnyContext();
        _logger.LogRequest(response);
        if (!IsSuccessful(response) || response.Shards is { Failed: > 0 })
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not refresh {index}"), response.OriginalException());
    }

    private async Task<long?> CountAsync(ReindexWorkItem workItem, string index)
    {
        try
        {
            return await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                var response = await _client.CountAsync<object>(d => d.Indices(index), ct).AnyContext();
                _logger.LogRequest(response);
                if (IsSuccessful(response) && response.Shards.Failed is 0)
                    return response.Count;

                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not count the documents of {index}"), response.OriginalException());
            }).AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to get doc count for {Index}: {Message}", index, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Returns how far every shard of the old index has been written.
    /// </summary>
    private async Task<WriteState> GetWriteStateAsync(ReindexWorkItem workItem)
    {
        return await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var settings = await GetIndexSettingsAsync(workItem, workItem.OldIndex).AnyContext();
            int? shardCount = settings.NumberOfShards?.Match(count => count, count => Int32.Parse(count!));

            var response = await _client.Indices.StatsAsync(s => s.Indices(workItem.OldIndex).Level(Level.Shards), ct).AnyContext();
            _logger.LogRequest(response);

            // A shard that isn't available or is moving to another node can be missing from the response, without an error.
            if (IsSuccessful(response) && response.Shards.Failed is 0 && response.Indices is { Count: 1 } indices
                && indices.Values.First().Shards is { } shards && shards.Count == shardCount)
            {
                var sequenceNumbers = shards.OrderBy(s => Int32.Parse(s.Key)).Select(s => s.Value.FirstOrDefault(c => c.Routing is { Primary: true })?.SeqNo).ToList();
                if (!sequenceNumbers.Contains(null))
                    return new WriteState(sequenceNumbers.Select(s => new ShardWriteState(s!.MaxSeqNo, s.GlobalCheckpoint)).ToList());
            }

            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not read the sequence numbers of the old index"), response.OriginalException());
        }).AnyContext();
    }

    private Query CreateRangeQuery(string? timestampField, DateTime start)
    {
        var descriptor = new QueryDescriptor<object>();
        if (!String.IsNullOrEmpty(timestampField))
            return descriptor.Range(dr => dr.Date(drr => drr.Field(timestampField).Gte(start)));

        return descriptor.Range(dr => dr.Term(tr => tr.Field(ID_FIELD).Gte(ObjectId.GenerateNewId(start).ToString())));
    }

    private int CalculateProgress(long total, long completed, int startProgress = 0, int endProgress = 100)
    {
        if (total == 0) return startProgress;
        return startProgress + (int)((100 * (double)completed / total) * (((double)endProgress - startProgress) / 100));
    }

    private static readonly TimeSpan _maxRetryDelay = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Computes the backoff delay before retrying a failed task status check, e.g. after Elasticsearch
    /// rejects the request due to indexing pressure (HTTP 429), starting at 1 second.
    /// </summary>
    internal static TimeSpan GetStatusRetryDelay(int failedAttempts) => GetRetryDelay(failedAttempts, TimeSpan.FromSeconds(1));

    /// <summary>
    /// Doubles the delay with every failed attempt up to 30 seconds so repeated failures don't hammer a struggling
    /// cluster, and applies +/-25% jitter so multiple reindex operations failing at the same time due to a
    /// cluster-wide condition don't retry in lockstep.
    /// </summary>
    private static TimeSpan GetRetryDelay(int failedAttempts, TimeSpan firstDelay)
    {
        double maxSeconds = _maxRetryDelay.TotalSeconds;
        double seconds = Math.Min(firstDelay.TotalSeconds * Math.Pow(2, Math.Max(failedAttempts, 1) - 1), maxSeconds);

        // The upper bound is limited before picking a delay, because limiting the result would make all late delays the same.
        double shortest = seconds * 0.75;
        double longest = Math.Min(seconds * 1.25, maxSeconds);
        return TimeSpan.FromSeconds(shortest + (longest - shortest) * Random.Shared.NextDouble());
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

    /// <param name="StartProgress">The progress to report when the pass starts.</param>
    /// <param name="EndProgress">The progress to report when the pass has finished.</param>
    /// <param name="CanRepeat">Whether to throw a <see cref="ReindexThrottledException"/> on load. Must be false while the old index refuses writes, because repeating takes longer, and if the new index may be in use, because copying again could replace newer documents.</param>
    private record ReindexPass(int StartProgress, int EndProgress, bool CanRepeat = false);

    private sealed class ReindexThrottledException(string? reason) : Exception(reason);

    private record WriteState(IReadOnlyList<ShardWriteState> Shards)
    {
        /// <summary>Returns the shards with writes that a copy made after <paramref name="earlier"/> may have missed.</summary>
        public IEnumerable<int> GetShardsChangedSince(WriteState earlier)
        {
            return Enumerable.Range(0, Shards.Count).Where(shard => Shards[shard].MaxSequenceNumber > earlier.Shards[shard].GlobalCheckpoint);
        }

        public bool HasSameWritesAs(WriteState other)
        {
            return Shards.Select(s => s.MaxSequenceNumber).SequenceEqual(other.Shards.Select(s => s.MaxSequenceNumber));
        }
    }

    /// <param name="MaxSequenceNumber">The sequence number of the latest write. Every write in a shard gets the next one.</param>
    /// <param name="GlobalCheckpoint">Every write up to this sequence number has reached the replicas too, which a copy may read from.</param>
    private record ShardWriteState(long MaxSequenceNumber, long GlobalCheckpoint);

    private record TaskWithReindexResponse
    {
        public bool Completed { get; init; }
        public TaskReindexInfo? Task { get; init; }
        public TaskReindexResult? Response { get; init; }
        public TaskReindexError? Error { get; init; }
    }

    private record TaskReindexInfo
    {
        public TaskReindexResult? Status { get; init; }
    }

    private record TaskReindexError
    {
        public string? Type { get; init; }
        public string? Reason { get; init; }
        public List<string>? ScriptStack { get; init; }
        public TaskCause? CausedBy { get; init; }
        public List<TaskShardFailure>? FailedShards { get; init; }
    }

    private record TaskShardFailure
    {
        public TaskCause? Reason { get; init; }
    }

    private record TaskCause
    {
        public string? Type { get; init; }
        public string? Reason { get; init; }
    }

    private record TaskReindexResult
    {
        public long Total { get; init; }
        public long Created { get; init; }
        public long Updated { get; init; }
        public long Deleted { get; init; }
        public long Noops { get; init; }
        public long VersionConflicts { get; init; }
        public bool TimedOut { get; init; }
        public string? Canceled { get; init; }

        public IReadOnlyCollection<BulkIndexByScrollFailure>? Failures { get; init; }

        /// <summary>The number of documents that a script didn't copy, with <c>ctx.op</c> set to <c>noop</c> or <c>delete</c>.</summary>
        [JsonIgnore]
        public long Skipped => Deleted + Noops;

        /// <summary>The number of documents that were handled, including those a script or a version conflict skipped.</summary>
        [JsonIgnore]
        public long Completed => Created + Updated + Deleted + Noops + VersionConflicts;
    }

    private record BulkIndexByScrollFailure
    {
        /// <summary>Why a document could not be written.</summary>
        public Error? Cause { get; init; }

        /// <summary>Why a shard could not be read.</summary>
        public Error? Reason { get; init; }

        [JsonIgnore]
        public string? Message => (Cause ?? Reason)?.Reason;

        public string? Id { get; init; }
        public string? Index { get; init; }
        public int Status { get; init; }
        public string? Type { get; init; }
    }
}
