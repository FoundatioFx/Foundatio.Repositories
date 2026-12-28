using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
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
using Foundatio.Repositories.Exceptions;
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
    /// Copies the old index to the new one, moves the aliases and, if requested, deletes the old index.
    /// </summary>
    /// <remarks>
    /// Elasticsearch refuses writes to the old index with the status 403 while the last changes are copied and the aliases move.
    /// An old index that is kept still refuses writes afterwards, because they would be missing from the new index.
    /// </remarks>
    /// <exception cref="RepositoryException">Not every document was copied, or the aliases could not be moved. The old index is kept.</exception>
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

        // Documents may have changed in the new index since the alias moved, and copying everything again would replace them.
        if (!workItem.StartUtc.HasValue && await HasAliasMovedAsync(workItem).AnyContext())
        {
            _logger.LogWarning("Not reindexing {OldIndex} -> {NewIndex} because alias {Alias} has already moved. If the old index still exists, compare both before you delete it", workItem.OldIndex, workItem.NewIndex, workItem.Alias);
            await progressCallbackAsync(100, "Alias has already moved").AnyContext();
            return;
        }

        if (await RefusesWritesAsync(workItem).AnyContext())
            _logger.LogWarning("{OldIndex} already refuses writes. It stays that way during the reindex, unless you set index.blocks.write to false in its settings", workItem.OldIndex);

        var startTime = _timeProvider.GetUtcNow().UtcDateTime.AddSeconds(-1);
        await progressCallbackAsync(0, "Starting reindex...").AnyContext();

        // A reindex only sees refreshed documents, and the second pass doesn't look for changes made before the start time.
        await RefreshAsync(workItem.OldIndex).AnyContext();
        var firstPassResult = await InternalReindexAsync(workItem, progressCallbackAsync, 0, 90, workItem.StartUtc).AnyContext();
        await progressCallbackAsync(91, $"Total: {firstPassResult.Total:N0} Completed: {firstPassResult.Completed:N0}").AnyContext();

        var (oldCount, newCount) = await SwitchToNewIndexAsync(workItem, progressCallbackAsync, startTime, firstPassResult.Skipped).AnyContext();
        await progressCallbackAsync(98, $"Updated aliases: {workItem.Alias} Remove: {workItem.OldIndex} Add: {workItem.NewIndex}").AnyContext();

        if (workItem.DeleteOld && newCount >= oldCount)
            await DeleteOldIndexAsync(workItem, progressCallbackAsync).AnyContext();

        await progressCallbackAsync(100, "Reindex complete").AnyContext();
    }

    /// <summary>
    /// Copies the last changes and moves the aliases while the old index refuses writes, so that no write can be lost in between.
    /// </summary>
    private async Task<(long OldCount, long NewCount)> SwitchToNewIndexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, DateTime startTime, long skippedCount)
    {
        // Someone else blocked the writes, or an earlier reindex was interrupted here. Only remove a block that this reindex has set.
        bool isBlocked = await RefusesWritesAsync(workItem).AnyContext();

        try
        {
            if (!isBlocked)
                await BlockWritesAsync(workItem).AnyContext();

            skippedCount += await CopyChangesAsync(workItem, progressCallbackAsync, startTime).AnyContext();

            await RefreshAsync(workItem.NewIndex).AnyContext();
            long oldCount = await CountAsync(workItem.OldIndex).AnyContext();
            long newCount = await CountAsync(workItem.NewIndex).AnyContext();
            await progressCallbackAsync(97, $"Old Docs: {oldCount} New Docs: {newCount}").AnyContext();

            if (!workItem.StartUtc.HasValue && newCount + skippedCount < oldCount)
                throw new RepositoryException($"Reindex {workItem.OldIndex} -> {workItem.NewIndex} is incomplete: only {newCount:N0} of {oldCount:N0} documents are in the new index");

            await MoveAliasesAsync(workItem).AnyContext();
            return (oldCount, newCount);
        }
        catch (Exception) when (!isBlocked)
        {
            // This is safe even if it is unknown whether the aliases have moved, because Elasticsearch applies both changes in order.
            await AllowWritesAsync(workItem).AnyContext();
            throw;
        }
    }

    private async Task<bool> RefusesWritesAsync(ReindexWorkItem workItem)
    {
        return await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var response = await _client.Indices.GetSettingsAsync(d => d.Indices(workItem.OldIndex), ct).AnyContext();
            _logger.LogRequest(response);
            if (!response.IsValidResponse || !response.Settings.TryGetValue(workItem.OldIndex, out var state))
                throw new RepositoryException(response.GetErrorMessage($"Error reading the settings of {workItem.OldIndex}"), response.OriginalException());

            return state.Settings?.Index?.Blocks?.Write is true;
        }).AnyContext();
    }

    /// <summary>
    /// Makes the old index refuse writes. Writes that Elasticsearch accepted before have finished when this returns.
    /// </summary>
    private async Task BlockWritesAsync(ReindexWorkItem workItem)
    {
        await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var response = await _client.Indices.AddBlockAsync(workItem.OldIndex, IndicesBlockOptions.Write, ct).AnyContext();
            _logger.LogRequest(response);
            if (response is { IsValidResponse: true, ShardsAcknowledged: true })
                return;

            // The block may exist anyway, and Elasticsearch only waits for writes in progress when it adds a new one.
            await AllowWritesAsync(workItem).AnyContext();
            throw new RepositoryException(response.GetErrorMessage($"Error blocking writes to {workItem.OldIndex}"), response.OriginalException());
        }).AnyContext();
    }

    private async Task AllowWritesAsync(ReindexWorkItem workItem)
    {
        try
        {
            await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                var response = await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(workItem.OldIndex, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), ct).AnyContext();
                _logger.LogRequest(response);
                if (!response.IsValidResponse)
                    throw new RepositoryException(response.GetErrorMessage($"Error allowing writes to {workItem.OldIndex}"), response.OriginalException());
            }).AnyContext();
        }
        catch (Exception ex)
        {
            // Don't hide the error that stopped the reindex.
            _logger.LogError(ex, "{OldIndex} still refuses writes. Set index.blocks.write to false in its settings to allow them: {Message}", workItem.OldIndex, ex.Message);
        }
    }

    private async Task RefreshAsync(string index)
    {
        await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var response = await _client.Indices.RefreshAsync(Indices.Index(index), ct).AnyContext();
            _logger.LogRequest(response);
            if (!response.IsValidResponse || response.Shards is { Failed: > 0 })
                throw new RepositoryException(response.GetErrorMessage($"Error refreshing {index}"), response.OriginalException());
        }).AnyContext();
    }

    private async Task<long> CountAsync(string index)
    {
        return await _resiliencePolicy.ExecuteAsync(async ct =>
        {
            var response = await _client.CountAsync<object>(d => d.Indices(index), ct).AnyContext();
            _logger.LogRequest(response);
            if (!response.IsValidResponse || response.Shards.Failed > 0)
                throw new RepositoryException(response.GetErrorMessage($"Error counting the documents of {index}"), response.OriginalException());

            return response.Count;
        }).AnyContext();
    }

    private async Task MoveAliasesAsync(ReindexWorkItem workItem)
    {
        if (workItem.OldIndex != workItem.NewIndex)
        {
            var aliases = await GetIndexAliasesAsync(workItem.OldIndex).AnyContext();
            if (!String.IsNullOrEmpty(workItem.Alias) && !aliases.Contains(workItem.Alias))
                aliases.Add(workItem.Alias);

            if (aliases.Count > 0)
            {
                // Build list of actions - each action is either an Add or Remove
                var aliasActions = new List<IndexUpdateAliasesAction>();

                foreach (string alias in aliases)
                {
                    // Remove from old index
                    aliasActions.Add(new IndexUpdateAliasesAction { Remove = new RemoveAction { Alias = alias, Index = workItem.OldIndex } });
                    // Add to new index
                    aliasActions.Add(new IndexUpdateAliasesAction { Add = new AddAction { Alias = alias, Index = workItem.NewIndex } });
                }

                var bulkResponse = await _client.Indices.UpdateAliasesAsync(x => x.Actions(aliasActions)).AnyContext();

                // Elasticsearch may have moved the aliases although the response was lost.
                if (!bulkResponse.IsValidResponse && !await _resiliencePolicy.ExecuteAsync(async _ => await HasAliasMovedAsync(workItem).AnyContext()).AnyContext())
                {
                    _logger.LogErrorRequest(bulkResponse, "Error updating aliases during reindex");
                    throw new RepositoryException(bulkResponse.GetErrorMessage($"Error moving aliases from {workItem.OldIndex} to {workItem.NewIndex}"), bulkResponse.OriginalException());
                }

                _logger.LogRequest(bulkResponse);
            }
        }
    }

    /// <summary>
    /// Copies the documents that changed during the first pass and returns how many of them the script skipped.
    /// </summary>
    private async Task<long> CopyChangesAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, DateTime startTime)
    {
        // This copy isn't throttled, because the application can't write until it is done.
        workItem = workItem with { ReindexRequestsPerSecond = null };
        long skippedCount = 0;

        // A reindex only sees refreshed documents.
        await RefreshAsync(workItem.OldIndex).AnyContext();

        if (!String.IsNullOrEmpty(workItem.TimestampField))
        {
            skippedCount = (await InternalReindexAsync(workItem, progressCallbackAsync, 92, 96, startTime).AnyContext()).Skipped;
        }
        else
        {
            var sampleResult = await GetSampleDocumentIdAsync(workItem.OldIndex).AnyContext();

            async Task RunObjectIdSecondPassAsync()
            {
                skippedCount = (await InternalReindexAsync(workItem, progressCallbackAsync, 92, 96, startTime).AnyContext()).Skipped;
            }

            switch (sampleResult.Status)
            {
                case SampleIdStatus.Empty:
                    _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Source index is empty, skipping second pass.", workItem.OldIndex, workItem.NewIndex);
                    break;

                case SampleIdStatus.Found when ObjectId.TryParse(sampleResult.Id!, out var unused):
                    _logger.LogInformation("Reindex {OldIndex} -> {NewIndex}: Using ObjectId-based second pass (no TimestampField).", workItem.OldIndex, workItem.NewIndex);
                    await RunObjectIdSecondPassAsync().AnyContext();
                    break;

                case SampleIdStatus.Found:
                    _logger.LogWarning(
                        "Reindex {OldIndex} -> {NewIndex}: No TimestampField and IDs are not ObjectIds (sample: {SampleId}). Cannot perform second-pass catch-up. Updates made during reindex may be lost, and added documents stop it. Block writes to the old index before the reindex, or consider adding IHaveDates to your model or using ObjectId-format IDs.",
                        workItem.OldIndex, workItem.NewIndex, sampleResult.Id);
                    break;

                case SampleIdStatus.Failed:
                    _logger.LogWarning(sampleResult.Exception,
                        "Reindex {OldIndex} -> {NewIndex}: Failed to sample document ID ({Error}). Attempting ObjectId-based second pass anyway.",
                        workItem.OldIndex, workItem.NewIndex, sampleResult.Error);
                    await RunObjectIdSecondPassAsync().AnyContext();
                    break;
            }
        }

        return skippedCount;
    }

    private async Task DeleteOldIndexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync)
    {
        var deleteIndexResponse = await _client.Indices.DeleteAsync(Indices.Index(workItem.OldIndex)).AnyContext();
        _logger.LogRequest(deleteIndexResponse);
        if (!deleteIndexResponse.IsValidResponse)
            _logger.LogWarning("Failed to delete old index {OldIndex}: {Error}", workItem.OldIndex, deleteIndexResponse.ElasticsearchServerError);

        if (deleteIndexResponse.IsValidResponse)
            await progressCallbackAsync(99, $"Deleted index: {workItem.OldIndex}").AnyContext();
        else
            await progressCallbackAsync(99, $"Failed to delete old index {workItem.OldIndex}: {deleteIndexResponse.ElasticsearchServerError}").AnyContext();
    }

    /// <summary>
    /// Copies the documents and returns once Elasticsearch has confirmed that it processed every one of them. Throws otherwise.
    /// </summary>
    private async Task<ReindexResult> InternalReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, int startProgress = 0, int endProgress = 100, DateTime? startTime = null, CancellationToken cancellationToken = default)
    {
        var query = startTime.HasValue ? CreateRangeQuery(workItem.TimestampField, startTime.Value) : null;

        var result = await _resiliencePolicy.ExecuteAsync(async ct =>
        {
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
            }, ct).AnyContext();
            _logger.LogRequest(response);

            return response;
        }, cancellationToken).AnyContext();

        if (result.Task is null)
        {
            _logger.LogError("Reindex failed to start - no task returned. Response valid: {IsValid}, Reason: {Reason}",
                result.IsValidResponse, result.ElasticsearchServerError?.Error?.Reason ?? "Unknown");
            _logger.LogErrorRequest(result, "Reindex failed");
            throw new RepositoryException(result.GetErrorMessage($"Reindex {workItem.OldIndex} -> {workItem.NewIndex} did not start"), result.OriginalException());
        }

        _logger.LogInformation("Reindex Task Id: {ReindexTaskId}", result.Task.FullyQualifiedId);
        _logger.LogRequest(result);
        long totalDocs = result.Total ?? 0;

        // The result and the failed documents are only in the raw response, which the client discards by default.
        var statusRequest = new GetTasksRequest(result.Task.FullyQualifiedId) { RequestConfiguration = new RequestConfiguration { DisableDirectStreaming = true } };
        bool taskSuccess = false;
        string error = "it was canceled";
        TaskReindexResult? lastReindexResponse = null;
        int statusGetFails = 0;
        long lastProgress = 0;
        var noProgressTimeout = GetNoProgressTimeout(workItem);
        var sw = Stopwatch.StartNew();
        do
        {
            var status = await _client.Tasks.GetAsync(statusRequest, cancellationToken).AnyContext();
            if (status.IsValidResponse)
            {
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
                    error = $"the status of task {result.Task.FullyQualifiedId} could not be read";
                    break;
                }

                // Back off before retrying so a struggling cluster (e.g. rejecting requests due to
                // indexing pressure) isn't hammered with an immediate retry.
                await Task.Delay(GetStatusRetryDelay(statusGetFails), _timeProvider, cancellationToken).AnyContext();
                continue;
            }

            statusGetFails = 0;

            var response = JsonSerializer.Deserialize<TaskWithReindexResponse>(status.ApiCallDetails.ResponseBodyInBytes, _taskSerializerOptions);
            if (response?.Error != null)
            {
                _logger.LogError("Error reindex: {Type}, {Reason}, Cause: {CausedBy} Stack: {Stack}", response.Error.Type, response.Error.Reason, response.Error.CausedBy?.Reason, String.Join("\r\n", response.Error.ScriptStack ?? new List<string>()));
                error = $"{response.Error.Type}: {response.Error.Reason} {response.Error.CausedBy?.Reason}".TrimEnd();
                break;
            }

            lastReindexResponse = response?.Response;

            // Extract status values from the raw JSON. The Status property is object? and may be
            // deserialized as JsonElement or IDictionary<string, object> depending on serializer config.
            TaskStatusValues? taskStatus = null;
            if (status.Task.Status is JsonElement jsonElement)
            {
                taskStatus = new TaskStatusValues
                {
                    Total = jsonElement.TryGetProperty("total", out var totalProp) ? totalProp.GetInt64() : 0,
                    Created = jsonElement.TryGetProperty("created", out var createdProp) ? createdProp.GetInt64() : 0,
                    Updated = jsonElement.TryGetProperty("updated", out var updatedProp) ? updatedProp.GetInt64() : 0,
                    Deleted = jsonElement.TryGetProperty("deleted", out var deletedProp) ? deletedProp.GetInt64() : 0,
                    Noops = jsonElement.TryGetProperty("noops", out var noopsProp) ? noopsProp.GetInt64() : 0,
                    VersionConflicts = jsonElement.TryGetProperty("version_conflicts", out var conflictsProp) ? conflictsProp.GetInt64() : 0
                };
            }
            else if (status.Task.Status is IDictionary<string, object> dict)
            {
                taskStatus = new TaskStatusValues
                {
                    Total = dict.TryGetValue("total", out var totalVal) ? Convert.ToInt64(totalVal) : 0,
                    Created = dict.TryGetValue("created", out var createdVal) ? Convert.ToInt64(createdVal) : 0,
                    Updated = dict.TryGetValue("updated", out var updatedVal) ? Convert.ToInt64(updatedVal) : 0,
                    Deleted = dict.TryGetValue("deleted", out var deletedVal) ? Convert.ToInt64(deletedVal) : 0,
                    Noops = dict.TryGetValue("noops", out var noopsVal) ? Convert.ToInt64(noopsVal) : 0,
                    VersionConflicts = dict.TryGetValue("version_conflicts", out var conflictsVal) ? Convert.ToInt64(conflictsVal) : 0
                };
            }
            else if (status.Task.Status != null)
            {
                _logger.LogWarning("Unexpected task status type {StatusType}: {Status}", status.Task.Status.GetType().Name, status.Task.Status);
            }

            long lastCompleted = (taskStatus?.Created ?? 0) + (taskStatus?.Updated ?? 0) + (taskStatus?.Deleted ?? 0) + (taskStatus?.Noops ?? 0);

            // restart the stop watch if there was progress made
            if (lastCompleted > lastProgress)
                sw.Restart();
            lastProgress = lastCompleted;

            string lastMessage = $"[{workItem.NewIndex}] Total: {taskStatus?.Total:N0} Completed: {lastCompleted:N0} VersionConflicts: {taskStatus?.VersionConflicts:N0}";
            await progressCallbackAsync(CalculateProgress(taskStatus?.Total ?? 0, lastCompleted, startProgress, endProgress), lastMessage).AnyContext();

            if (status.Completed)
            {
                taskSuccess = lastReindexResponse is not null;
                error = "Elasticsearch did not return the result";
                break;
            }

            // waited longer than noProgressTimeout (extended beyond the 10 minute default when
            // ReindexRequestsPerSecond makes Elasticsearch's own inter-batch pause longer than that) with
            // no progress made
            if (sw.Elapsed > noProgressTimeout)
            {
                _logger.LogError("Timed out waiting for reindex {OldIndex} -> {NewIndex}. NoProgressTimeout: {NoProgressTimeout}", workItem.OldIndex, workItem.NewIndex, noProgressTimeout);
                error = $"it made no progress for {noProgressTimeout}";
                break;
            }

            var timeToWait = TimeSpan.FromSeconds(totalDocs < 100000 ? 1 : 10);
            if ((taskStatus?.Total ?? 0) < 100)
                timeToWait = TimeSpan.FromMilliseconds(100);

            await Task.Delay(timeToWait, _timeProvider, cancellationToken).AnyContext();
        } while (!cancellationToken.IsCancellationRequested);
        sw.Stop();

        if (!taskSuccess)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning("Reindex cancelled for {OldIndex} -> {NewIndex}. ReindexTaskId: {ReindexTaskId}, LastProgress: {LastProgress}, TotalDocs: {TotalDocs}, Elapsed: {Elapsed}",
                    workItem.OldIndex, workItem.NewIndex, result.Task.FullyQualifiedId, lastProgress, totalDocs, sw.Elapsed);
            }
            else
            {
                _logger.LogError("Reindex abandoned for {OldIndex} -> {NewIndex}. ReindexTaskId: {ReindexTaskId}, StatusFails: {StatusFails}, LastProgress: {LastProgress}, TotalDocs: {TotalDocs}, Elapsed: {Elapsed}",
                    workItem.OldIndex, workItem.NewIndex, result.Task.FullyQualifiedId, statusGetFails, lastProgress, totalDocs, sw.Elapsed);
            }

            await TryCancelTaskAsync(result.Task, workItem.OldIndex, workItem.NewIndex).AnyContext();
        }

        if (lastReindexResponse?.Failures is { Count: > 0 } failures)
        {
            _logger.LogError("Error while reindexing result");

            if (await CreateFailureIndexAsync(workItem).AnyContext())
            {
                foreach (var failure in failures)
                    await HandleFailureAsync(workItem, failure).AnyContext();
            }

            taskSuccess = false;
            error = $"{failures.Count:N0} document(s) could not be copied, see {workItem.NewIndex}-error. The first error is: {failures.First().Cause?.Reason}";
        }

        long total = lastReindexResponse?.Total ?? 0;
        long versionConflicts = lastReindexResponse?.VersionConflicts ?? 0;
        long completed = (lastReindexResponse?.Created ?? 0) + (lastReindexResponse?.Updated ?? 0) + (lastReindexResponse?.Deleted ?? 0) + (lastReindexResponse?.Noops ?? 0);
        string message = $"Total: {total:N0} Completed: {completed:N0} VersionConflicts: {versionConflicts:N0}";
        await progressCallbackAsync(CalculateProgress(total, completed, startProgress, endProgress), message).AnyContext();

        // Elasticsearch reports a task that was canceled or timed out as completed, without an error.
        if (taskSuccess && (lastReindexResponse?.Canceled is not null || completed + versionConflicts < total))
        {
            taskSuccess = false;
            error = $"only {completed:N0} of {total:N0} documents were processed";
        }

        if (!taskSuccess)
            throw new RepositoryException($"Reindex {workItem.OldIndex} -> {workItem.NewIndex} is incomplete: {error}");

        return new ReindexResult { Total = total, Completed = completed, Skipped = (lastReindexResponse?.Deleted ?? 0) + (lastReindexResponse?.Noops ?? 0) };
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

    private async Task HandleFailureAsync(ReindexWorkItem workItem, BulkIndexByScrollFailure failure)
    {
        _logger.LogError("Error reindexing document {Index}/{Id}: [{Status}] {Message}", workItem.OldIndex, failure.Id, failure.Status, failure.Cause?.Reason);

        if (String.IsNullOrEmpty(failure.Id))
        {
            _logger.LogWarning("Skipping error document fetch: failure has no document Id");
            return;
        }

        var gr = await _client.GetAsync<object>(request: new GetRequest(workItem.OldIndex, failure.Id)).AnyContext();

        if (!gr.IsValidResponse)
        {
            _logger.LogErrorRequest(gr, "Error getting document {Index}/{Id}", workItem.OldIndex, failure.Id);
            return;
        }

        _logger.LogRequest(gr);
        var errorDocument = new
        {
            failure.Index,
            failure.Id,
            gr.Version,
            gr.Routing,
            gr.Source,
            Cause = new
            {
                Type = failure.Cause?.Type,
                Reason = failure.Cause?.Reason,
                StackTrace = failure.Cause?.StackTrace
            },
            failure.Status,
            gr.Found,
        };
        var indexResponse = await _client.IndexAsync(errorDocument, i => i.Index($"{workItem.NewIndex}-error"));
        if (indexResponse.IsValidResponse)
            _logger.LogRequest(indexResponse);
        else
            _logger.LogErrorRequest(indexResponse, "Error indexing document {Index}/{Id}", $"{workItem.NewIndex}-error", gr.Id);
    }

    /// <summary>
    /// Attempts to cancel the Elasticsearch server-side reindex task. Best-effort — failures are logged but not propagated.
    /// </summary>
    private async Task TryCancelTaskAsync(TaskId reindexTaskId, string oldIndex, string newIndex)
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var response = await _client.Tasks.CancelAsync(c => c.TaskId(reindexTaskId), cts.Token).AnyContext();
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

    private async Task<List<string>> GetIndexAliasesAsync(string index)
    {
        var aliasesResponse = await _client.Indices.GetAliasAsync(Indices.Index(index)).AnyContext();
        _logger.LogRequest(aliasesResponse);

        if (aliasesResponse.IsValidResponse)
        {
#if ELASTICSEARCH9
            var indices = aliasesResponse.Aliases;
#else
            var indices = aliasesResponse.Values;
#endif
            if (indices != null && indices.Count > 0)
            {
                var aliases = indices.SingleOrDefault(a => String.Equals(a.Key, index));
                if (aliases.Value?.Aliases != null)
                    return aliases.Value.Aliases.Select(a => a.Key).ToList();
            }

            return [];
        }

        if (aliasesResponse.ApiCallDetails is { HttpStatusCode: 404 })
            return [];

        _logger.LogWarning("Failed to get aliases for index {Index}: {Error}", index,
            aliasesResponse.ElasticsearchServerError?.Error?.Reason ?? "Unknown error");

        return [];
    }

    /// <summary>
    /// Returns true if only the new index has the alias. Before the reindex both have it if the new version declares it.
    /// </summary>
    private async Task<bool> HasAliasMovedAsync(ReindexWorkItem workItem)
    {
        if (String.IsNullOrEmpty(workItem.Alias))
            return false;

        var response = await _client.Indices.GetAliasAsync(d => d.Name(workItem.Alias)).AnyContext();
        _logger.LogRequest(response);

        if (response.ApiCallDetails is { HttpStatusCode: 404 })
            return false;

        if (!response.IsValidResponse)
            throw new RepositoryException(response.GetErrorMessage($"Error checking if alias {workItem.Alias} has moved"), response.OriginalException());

#if ELASTICSEARCH9
        var indexes = response.Aliases;
#else
        var indexes = response.Values;
#endif
        return indexes is not null && indexes.ContainsKey(workItem.NewIndex) && !indexes.ContainsKey(workItem.OldIndex);
    }

    private Query CreateRangeQuery(string? timestampField, DateTime start)
    {
        var descriptor = new QueryDescriptor<object>();
        if (!String.IsNullOrEmpty(timestampField))
            return descriptor.Range(dr => dr.Date(drr => drr.Field(timestampField).Gte(start)));

        return descriptor.Range(dr => dr.Term(tr => tr.Field(ID_FIELD).Gte(ObjectId.GenerateNewId(start).ToString())));
    }

    private enum SampleIdStatus { Found, Empty, Failed }

    private sealed record SampleIdResult(SampleIdStatus Status, string? Id = null, string? Error = null, Exception? Exception = null);

    private async Task<SampleIdResult> GetSampleDocumentIdAsync(string index)
    {
        var response = await _client.SearchAsync<IDictionary<string, object>>(d => d
            .Indices(index)
            .Source(new SourceConfig(false))
            .Size(1)
        ).AnyContext();

        _logger.LogRequest(response);

        if (!response.IsValidResponse)
            return new SampleIdResult(SampleIdStatus.Failed, Error: response.GetErrorMessage("Search failed"), Exception: response.OriginalException());

        if (!response.Hits.Any())
            return new SampleIdResult(SampleIdStatus.Empty);

        return new SampleIdResult(SampleIdStatus.Found, Id: response.Hits.First().Id);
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

        /// <summary>The number of documents that the script didn't copy.</summary>
        public long Skipped { get; init; }
    }

    private record TaskWithReindexResponse
    {
        public TaskReindexResult? Response { get; init; }
        public TaskReindexError? Error { get; init; }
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
        public string? Canceled { get; init; }

        public IReadOnlyCollection<BulkIndexByScrollFailure>? Failures { get; init; }
    }

    private record TaskStatusValues
    {
        public long Total { get; init; }
        public long Created { get; init; }
        public long Updated { get; init; }
        public long Deleted { get; init; }
        public long Noops { get; init; }
        public long VersionConflicts { get; init; }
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
