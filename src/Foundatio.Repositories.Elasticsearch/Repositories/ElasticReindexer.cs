using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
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

    // Clients set the timestamps, so their clocks can be behind and their writes can arrive late.
    private static readonly TimeSpan _catchUpMargin = TimeSpan.FromMinutes(5);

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
    /// Copies <see cref="ReindexWorkItem.OldIndex"/> to <see cref="ReindexWorkItem.NewIndex"/>, moves the aliases to the new
    /// index and, when <see cref="ReindexWorkItem.DeleteOld"/> is set, deletes the old index.
    /// </summary>
    /// <remarks>
    /// The aliases only move after every document was copied, or every document changed since <see cref="ReindexWorkItem.StartUtc"/>
    /// if it is set. The old index is only deleted if no change was missed and the number of copied documents matches; otherwise
    /// it is kept and a warning is logged. An exception thrown by <paramref name="progressCallbackAsync"/> stops the reindex,
    /// unless the aliases have already moved.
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
        if (await WasAlreadyReindexedAsync(workItem).AnyContext())
        {
            if (await OldIndexExistsAsync(workItem).AnyContext())
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"alias {workItem.Alias} has already moved, so copying the old index again could overwrite newer documents. If an earlier reindex failed after moving the alias, copy the missing documents before deleting the old index");

            _logger.LogInformation("Reindex {OldIndex} -> {NewIndex} has already completed", workItem.OldIndex, workItem.NewIndex);
            await progressCallbackAsync(100, "Reindex already complete").AnyContext();
            return;
        }

        var firstPassTime = _timeProvider.GetUtcNow().UtcDateTime;
        var firstPassState = await GetWriteStateAsync(workItem.OldIndex).AnyContext();
        await progressCallbackAsync(0, "Starting reindex...").AnyContext();
        var firstPassResult = await InternalReindexAsync(workItem, progressCallbackAsync, 0, 85, workItem.StartUtc.HasValue ? CreateRangeQuery(workItem.TimestampField, workItem.StartUtc.Value) : null).AnyContext();

        // Catch up before moving the aliases so that the new index isn't missing the writes made during the first pass.
        bool canCatchUp = !String.IsNullOrEmpty(workItem.TimestampField) || await HasObjectIdsAsync(workItem).AnyContext();
        var catchUpTime = _timeProvider.GetUtcNow().UtcDateTime;
        var catchUpState = await GetWriteStateAsync(workItem.OldIndex).AnyContext();

        // The new index isn't in use yet, so the first catch-up can safely copy more than necessary. The last one can overwrite newer documents.
        var catchUpQuery = canCatchUp ? CreateRangeQuery(workItem.TimestampField, firstPassTime.Subtract(_catchUpMargin)) : null;
        var lastCatchUpQuery = canCatchUp ? CreateRangeQuery(workItem.TimestampField, catchUpTime.AddSeconds(-1)) : null;
        if (canCatchUp)
            await InternalReindexAsync(workItem, progressCallbackAsync, 85, 90, catchUpQuery).AnyContext();
        else if (await HasUncopiedChangesAsync(workItem, firstPassState, catchUpState, null).AnyContext())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "the old index may have changed during the reindex, and its documents have neither a timestamp field nor ObjectId ids to find the changes by. Pause writes and run the reindex again");

        await RefreshAsync(workItem, workItem.NewIndex).AnyContext();
        long? copiedCount = await CountAsync(workItem.NewIndex).AnyContext();

        await progressCallbackAsync(91, $"Total: {firstPassResult.Total:N0} Completed: {firstPassResult.Completed:N0}").AnyContext();
        var aliases = await MoveAliasesAsync(workItem).AnyContext();

        // Writes accepted by the old index until now still need to be copied, so a failing callback can't stop the reindex anymore.
        var reportProgressAsync = progressCallbackAsync;
        progressCallbackAsync = async (progress, message) =>
        {
            try
            {
                await reportProgressAsync(progress, message).AnyContext();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error reporting reindex progress for {OldIndex} -> {NewIndex}: {Message}", workItem.OldIndex, workItem.NewIndex, ex.Message);
            }
        };

        if (aliases.Count > 0)
            await progressCallbackAsync(92, $"Updated aliases: {String.Join(", ", aliases)} Remove: {workItem.OldIndex} Add: {workItem.NewIndex}").AnyContext();

        var aliasMovedState = await GetWriteStateAsync(workItem.OldIndex).AnyContext();
        if (canCatchUp)
        {
            TaskReindexResult lastPassResult;
            try
            {
                lastPassResult = await InternalReindexAsync(workItem, progressCallbackAsync, 92, 96, lastCatchUpQuery).AnyContext();
            }
            catch (Exception ex)
            {
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"the aliases have moved, but documents written to the old index since {catchUpTime:O} may be missing from the new index. {ex.Message}", ex);
            }

            copiedCount += lastPassResult.Created;
            await progressCallbackAsync(97, $"Total: {lastPassResult.Total:N0} Completed: {lastPassResult.Completed:N0}").AnyContext();
        }

        if (workItem.DeleteOld)
        {
            // Not every change is found by its timestamp or id, for example a patch that leaves the timestamp alone.
            bool isEverythingCopied = !await HasUncopiedChangesAsync(workItem, firstPassState, aliasMovedState, catchUpQuery).AnyContext()
                && !await HasUncopiedChangesAsync(workItem, catchUpState, aliasMovedState, lastCatchUpQuery).AnyContext()
                && !await HasUncopiedChangesAsync(workItem, aliasMovedState, await GetWriteStateAsync(workItem.OldIndex).AnyContext(), null).AnyContext();
            await DeleteOldIndexAsync(workItem, progressCallbackAsync, isEverythingCopied, copiedCount).AnyContext();
        }

        await progressCallbackAsync(100, "Reindex complete").AnyContext();
    }

    private async Task DeleteOldIndexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, bool isEverythingCopied, long? copiedCount)
    {
        // The new index is already in use, so compare what was copied rather than what it holds now.
        long? oldCount = await CountAsync(workItem.OldIndex).AnyContext();
        await progressCallbackAsync(98, $"Old Docs: {oldCount} Copied Docs: {copiedCount}").AnyContext();

        if (!isEverythingCopied || oldCount is null || oldCount != copiedCount)
        {
            _logger.LogWarning("Keeping old index {OldIndex} after reindexing to {NewIndex} because it may hold changes that were not copied. Every change copied: {IsEverythingCopied}, Old Docs: {OldCount}, Copied Docs: {CopiedCount}",
                workItem.OldIndex, workItem.NewIndex, isEverythingCopied, oldCount, copiedCount);
            return;
        }

        var response = await _client.Indices.DeleteAsync(Indices.Index(workItem.OldIndex)).AnyContext();
        if (response.IsValidResponse)
        {
            _logger.LogRequest(response);
            await progressCallbackAsync(99, $"Deleted index: {workItem.OldIndex}").AnyContext();
        }
        else
        {
            _logger.LogErrorRequest(response, "Failed to delete old index {OldIndex}", workItem.OldIndex);
            await progressCallbackAsync(99, $"Failed to delete old index {workItem.OldIndex}: {response.ElasticsearchServerError}").AnyContext();
        }
    }

    private async Task<TaskReindexResult> InternalReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, int startProgress, int endProgress, Query? query)
    {
        var taskId = await _resiliencePolicy.ExecuteAsync(async ct => await StartReindexTaskAsync(workItem, query, ct).AnyContext()).AnyContext();
        _logger.LogInformation("Reindex Task Id: {ReindexTaskId}", taskId.FullyQualifiedId);

        TaskWithReindexResponse task;
        try
        {
            task = await WaitForReindexTaskAsync(workItem, taskId, progressCallbackAsync, startProgress, endProgress).AnyContext();
        }
        catch (Exception)
        {
            await TryCancelTaskAsync(taskId, workItem.OldIndex, workItem.NewIndex).AnyContext();
            throw;
        }

        if (task.Error is not null)
        {
            _logger.LogError("Error reindex: {Type}, {Reason}, Cause: {CausedBy} Stack: {Stack}", task.Error.Type, task.Error.Reason, task.Error.CausedBy?.Reason, String.Join("\r\n", task.Error.ScriptStack ?? []));
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"{task.Error.Type}: {task.Error.Reason} {task.Error.CausedBy?.Reason}".TrimEnd());
        }

        if (task.Response is null)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "Elasticsearch did not return the result of the reindex task");

        if (task.Response.Failures is { Count: > 0 } failures)
        {
            await RecordFailuresAsync(workItem, failures).AnyContext();
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"{failures.Count:N0} document(s) could not be copied, see the log and {workItem.NewIndex}-error. First failure: {failures.First().Cause?.Reason}");
        }

        // A canceled or timed out task also completes, without reporting an error.
        if (task.Response.Canceled is not null || task.Response.TimedOut || task.Response.Completed < task.Response.Total)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"only {task.Response.Completed:N0} of {task.Response.Total:N0} documents were processed");

        return task.Response;
    }

    private async Task<TaskId> StartReindexTaskAsync(ReindexWorkItem workItem, Query? query, CancellationToken cancellationToken)
    {
        // This also stops a task that was started by an earlier attempt whose response was lost.
        await CancelRunningReindexTasksAsync(workItem).AnyContext();

        // A reindex only sees refreshed documents.
        await RefreshAsync(workItem, workItem.OldIndex).AnyContext();

        var response = await _client.ReindexAsync(d =>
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

            if (workItem.ReindexRequestsPerSecond.HasValue)
                d.RequestsPerSecond(workItem.ReindexRequestsPerSecond.Value);

            if (!String.IsNullOrWhiteSpace(workItem.Script))
                d.Script(new Script { Source = workItem.Script });
        }, cancellationToken).AnyContext();

        if (response.Task is null)
        {
            _logger.LogErrorRequest(response, "Reindex failed to start");
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("Elasticsearch did not start the reindex"), response.OriginalException());
        }

        _logger.LogRequest(response);
        return response.Task;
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
            var task = response.IsValidResponse ? JsonSerializer.Deserialize<TaskWithReindexResponse>(response.ApiCallDetails.ResponseBodyInBytes, _taskSerializerOptions) : null;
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
    /// Stops every reindex that still writes to the new index, because it would overwrite newer documents with older ones.
    /// Elasticsearch keeps running a reindex task when the process that started it stops or never receives the task id.
    /// </summary>
    private async Task CancelRunningReindexTasksAsync(ReindexWorkItem workItem)
    {
        var taskIds = await GetRunningReindexTasksAsync(workItem).AnyContext();
        if (taskIds.Count == 0)
            return;

        foreach (var taskId in taskIds)
        {
            _logger.LogWarning("Canceling reindex task {ReindexTaskId} because it still writes to {NewIndex}", taskId.FullyQualifiedId, workItem.NewIndex);
            await TryCancelTaskAsync(taskId, workItem.OldIndex, workItem.NewIndex).AnyContext();
        }

        if ((await GetRunningReindexTasksAsync(workItem).AnyContext()).Count > 0)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "another reindex task still writes to the new index and could not be canceled");
    }

    private async Task<List<TaskId>> GetRunningReindexTasksAsync(ReindexWorkItem workItem)
    {
        var response = await _client.Tasks.ListAsync(t => t.Actions("*reindex").Detailed()).AnyContext();
        _logger.LogRequest(response);
        if (!response.IsValidResponse || response.NodeFailures is { Count: > 0 } || response.TaskFailures is { Count: > 0 })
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
            _logger.LogError("Error reindexing document {Index}/{Id}: [{Status}] {Message}", workItem.OldIndex, failure.Id, failure.Status, failure.Cause?.Reason);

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
            if (response.IsValidResponse)
                _logger.LogRequest(response);
            else
                _logger.LogErrorRequest(response, "Error getting document {Index}/{Id}", workItem.OldIndex, group.Key);

            if (!response.IsValidResponse || response.Hits.Count == 0)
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
        if (!createResponse.IsValidResponse)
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
        var indexResponse = await _client.IndexAsync(new IndexRequest<object>(errorDocument, errorIndex, null)).AnyContext();
        if (indexResponse.IsValidResponse)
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
            if (response.IsValidResponse)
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

    private async Task<List<string>> MoveAliasesAsync(ReindexWorkItem workItem)
    {
        var aliases = await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext();
        bool oldIndexHasAlias = aliases.Contains(workItem.Alias);
        if (!String.IsNullOrEmpty(workItem.Alias) && !oldIndexHasAlias)
            aliases.Add(workItem.Alias);

        if (aliases.Count == 0)
            return aliases;

        // Build list of actions - each action is either an Add or Remove
        var aliasActions = new List<IndexUpdateAliasesAction>();

        foreach (string alias in aliases)
        {
            // Remove from old index. MustExist fails the whole update if another process has already moved the alias.
            aliasActions.Add(new IndexUpdateAliasesAction { Remove = new RemoveAction { Alias = alias, Index = workItem.OldIndex, MustExist = oldIndexHasAlias && alias == workItem.Alias ? true : null } });
            // Add to new index
            aliasActions.Add(new IndexUpdateAliasesAction { Add = new AddAction { Alias = alias, Index = workItem.NewIndex } });
        }

        var response = await _client.Indices.UpdateAliasesAsync(x => x.Actions(aliasActions)).AnyContext();
        if (response.IsValidResponse)
        {
            _logger.LogRequest(response);
            return aliases;
        }

        _logger.LogErrorRequest(response, "Error updating aliases during reindex");

        // The update may have been applied even though the response was lost.
        List<string> newIndexAliases;
        try
        {
            newIndexAliases = await _resiliencePolicy.ExecuteAsync(async _ => await GetIndexAliasesAsync(workItem, workItem.NewIndex).AnyContext()).AnyContext();
        }
        catch (Exception ex)
        {
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, $"the aliases may have moved, check which index they point to. {ex.Message}", ex);
        }

        if (aliases.Except(newIndexAliases).Any())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not update aliases"), response.OriginalException());

        return aliases;
    }

    /// <summary>
    /// Returns true if the new index already has the alias, or if the old index lost its aliases to another index.
    /// </summary>
    private async Task<bool> WasAlreadyReindexedAsync(ReindexWorkItem workItem)
    {
        if (String.IsNullOrEmpty(workItem.Alias))
            return false;

        var indexes = await GetAliasesAsync(workItem, new GetAliasRequest(Names.Parse(workItem.Alias))).AnyContext();

        // With a start time the caller asks for the changes since then, which can also be copied after the alias has moved.
        if (indexes.ContainsKey(workItem.NewIndex))
            return !workItem.StartUtc.HasValue;

        return indexes.Count > 0 && (await GetIndexAliasesAsync(workItem, workItem.OldIndex).AnyContext()).Count == 0;
    }

    private async Task<List<string>> GetIndexAliasesAsync(ReindexWorkItem workItem, string index)
    {
        var indexes = await GetAliasesAsync(workItem, new GetAliasRequest(Indices.Index(index))).AnyContext();
        return indexes.TryGetValue(index, out var aliases) ? aliases.Aliases.Keys.ToList() : [];
    }

    private async Task<IReadOnlyDictionary<string, IndexAliases>> GetAliasesAsync(ReindexWorkItem workItem, GetAliasRequest request)
    {
        var response = await _client.Indices.GetAliasAsync(request).AnyContext();
        _logger.LogRequest(response);

        if (response.IsValidResponse)
        {
#if ELASTICSEARCH9
            return response.Aliases ?? new Dictionary<string, IndexAliases>();
#else
            return response.Values ?? new Dictionary<string, IndexAliases>();
#endif
        }

        if (response.ApiCallDetails is { HttpStatusCode: 404 })
            return new Dictionary<string, IndexAliases>();

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not read aliases"), response.OriginalException());
    }

    private async Task<bool> OldIndexExistsAsync(ReindexWorkItem workItem)
    {
        var response = await _client.Indices.ExistsAsync(workItem.OldIndex).AnyContext();
        _logger.LogRequest(response);
        if (response.ApiCallDetails.HasSuccessfulStatusCode || response.ApiCallDetails.HttpStatusCode is 404)
            return response.Exists;

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not check if the old index exists"), response.OriginalException());
    }

    private async Task RefreshAsync(ReindexWorkItem workItem, string index)
    {
        var response = await _client.Indices.RefreshAsync(Indices.Index(index)).AnyContext();
        _logger.LogRequest(response);
        if (!response.IsValidResponse || response.Shards is { Failed: > 0 })
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage($"could not refresh {index}"), response.OriginalException());
    }

    private async Task<long?> CountAsync(string index, Query? query = null, string? preference = null)
    {
        var response = await _client.CountAsync<object>(d =>
        {
            d.Indices(index);
            if (query is not null)
                d.Query(query);
            if (preference is not null)
                d.Preference(preference);
        }).AnyContext();
        _logger.LogRequest(response);
        if (response.IsValidResponse && response.Shards.Failed == 0)
            return response.Count;

        _logger.LogWarning("Failed to get doc count for {Index}: {Error}", index, response.ElasticsearchServerError);
        return null;
    }

    /// <summary>
    /// Returns true if the old index changed between the two states, unless <paramref name="catchUpQuery"/> matches every changed document.
    /// </summary>
    private async Task<bool> HasUncopiedChangesAsync(ReindexWorkItem workItem, List<(string Shard, long SequenceNumber)>? before, List<(string Shard, long SequenceNumber)>? after, Query? catchUpQuery)
    {
        if (before is null || after is null)
            return true;

        foreach (var (shard, sequenceNumber) in before.Except(after))
        {
            if (catchUpQuery is null)
                return true;

            var query = new BoolQuery
            {
                Filter = [new NumberRangeQuery("_seq_no") { Gt = sequenceNumber }],
                MustNot = [catchUpQuery]
            };
            if (await CountAsync(workItem.OldIndex, query, $"_shards:{shard}").AnyContext() is not 0)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Returns the highest sequence number of each shard, which increases with every write including deletes, or null if it can't be determined.
    /// </summary>
    private async Task<List<(string Shard, long SequenceNumber)>?> GetWriteStateAsync(string index)
    {
        var response = await _client.Indices.StatsAsync(s => s.Indices(index).Level(Level.Shards)).AnyContext();
        _logger.LogRequest(response);

        var shards = response.IsValidResponse && response.Indices is not null && response.Indices.TryGetValue(index, out var stats) ? stats.Shards : null;
        var sequenceNumbers = shards?.Select(s => (Shard: s.Key, SequenceNumber: s.Value.FirstOrDefault(c => c.Routing is { Primary: true })?.SeqNo?.MaxSeqNo)).ToList();
        if (sequenceNumbers is { Count: > 0 } && sequenceNumbers.All(s => s.SequenceNumber.HasValue))
            return sequenceNumbers.Select(s => (s.Shard, s.SequenceNumber.GetValueOrDefault())).ToList();

        _logger.LogWarning("Failed to get the sequence numbers of {Index}: {Error}", index, response.ElasticsearchServerError);
        return null;
    }

    private Query CreateRangeQuery(string? timestampField, DateTime start)
    {
        var descriptor = new QueryDescriptor<object>();
        if (!String.IsNullOrEmpty(timestampField))
            return descriptor.Range(dr => dr.Date(drr => drr.Field(timestampField).Gte(start)));

        return descriptor.Range(dr => dr.Term(tr => tr.Field(ID_FIELD).Gte(ObjectId.GenerateNewId(start).ToString())));
    }

    private async Task<bool> HasObjectIdsAsync(ReindexWorkItem workItem)
    {
        var response = await _client.SearchAsync<IDictionary<string, object>>(d => d
            .Indices(workItem.OldIndex)
            .Source(new SourceConfig(false))
            .Size(1)
        ).AnyContext();

        _logger.LogRequest(response);
        if (!response.IsValidResponse)
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, response.GetErrorMessage("could not check if the old index uses ObjectId ids"), response.OriginalException());

        return response.Hits.Count == 0 || ObjectId.TryParse(response.Hits.First().Id, out _);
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

        /// <summary>The number of documents that were handled, including those a script or a version conflict skipped.</summary>
        [JsonIgnore]
        public long Completed => Created + Updated + Deleted + Noops + VersionConflicts;
    }

    private record BulkIndexByScrollFailure
    {
        public Error? Cause { get; init; }
        public string? Id { get; init; }
        public string? Index { get; init; }
        public int Status { get; init; }
        public string? Type { get; init; }
    }
}
