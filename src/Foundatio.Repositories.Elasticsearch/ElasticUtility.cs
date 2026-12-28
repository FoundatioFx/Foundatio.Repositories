using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Resilience;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch;

public class ElasticUtility
{
    private readonly ElasticsearchClient _client;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly IResiliencePolicy _resiliencePolicy;

    public ElasticUtility(ElasticsearchClient client, ILogger logger) : this(client, TimeProvider.System, logger)
    {
    }

    public ElasticUtility(ElasticsearchClient client, TimeProvider timeProvider, ILogger logger)
        : this(client, timeProvider, new ResiliencePolicyProvider(), logger)
    {
    }

    public ElasticUtility(ElasticsearchClient client, TimeProvider timeProvider, IResiliencePolicyProvider resiliencePolicyProvider, ILogger logger)
    {
        _client = client;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger.Instance;

        resiliencePolicyProvider ??= new ResiliencePolicyProvider();
        _resiliencePolicy = resiliencePolicyProvider.GetPolicy<ElasticUtility>(
            fallback => fallback.WithMaxAttempts(3).WithDelay(TimeSpan.FromSeconds(2)),
            _logger, _timeProvider);
    }

    public async Task<bool> SnapshotRepositoryExistsAsync(string repository)
    {
        var repositoriesResponse = await _client.Snapshot.GetRepositoryAsync(r => r.Name(repository)).AnyContext();
        _logger.LogRequest(repositoriesResponse);
        return repositoriesResponse.IsValidResponse && repositoriesResponse.Repositories.Count() > 0;
    }

    public async Task<bool> SnapshotInProgressAsync(string? repository = null)
    {
        if (!String.IsNullOrEmpty(repository))
        {
            var snapshotsResponse = await _client.Snapshot.GetAsync(new Elastic.Clients.Elasticsearch.Snapshot.GetSnapshotRequest(repository, "*")).AnyContext();
            _logger.LogRequest(snapshotsResponse);
            if (snapshotsResponse.IsValidResponse)
            {
                foreach (var snapshot in snapshotsResponse.Snapshots ?? [])
                {
                    if (snapshot.State == "IN_PROGRESS")
                        return true;
                }
            }
        }
        else
        {
            var repositoriesResponse = await _client.Snapshot.GetRepositoryAsync().AnyContext();
            _logger.LogRequest(repositoriesResponse);
            if (!repositoriesResponse.IsValidResponse || repositoriesResponse.Repositories.Count() == 0)
                return false;

            foreach (var repo in repositoriesResponse.Repositories)
            {
                var snapshotsResponse = await _client.Snapshot.GetAsync(new Elastic.Clients.Elasticsearch.Snapshot.GetSnapshotRequest(repo.Key, "*")).AnyContext();
                _logger.LogRequest(snapshotsResponse);
                if (snapshotsResponse.IsValidResponse)
                {
                    foreach (var snapshot in snapshotsResponse.Snapshots ?? [])
                    {
                        if (snapshot.State == "IN_PROGRESS")
                            return true;
                    }
                }
            }
        }

        var tasksResponse = await _client.Tasks.ListAsync().AnyContext();
        _logger.LogRequest(tasksResponse);
        if (!tasksResponse.IsValidResponse)
        {
            _logger.LogWarning("Failed to list tasks: {Error}", tasksResponse.ElasticsearchServerError);
            return false;
        }

        foreach (var node in tasksResponse.Nodes?.Values ?? [])
        {
            foreach (var task in node.Tasks.Values)
            {
                if (task.Action.Contains("snapshot"))
                    return true;
            }
        }

        return false;
    }

    public async Task<ICollection<string>> GetSnapshotListAsync(string repository)
    {
        var snapshotsResponse = await _client.Snapshot.GetAsync(new Elastic.Clients.Elasticsearch.Snapshot.GetSnapshotRequest(repository, "*")).AnyContext();
        _logger.LogRequest(snapshotsResponse);
        if (!snapshotsResponse.IsValidResponse)
        {
            _logger.LogWarning("Failed to get snapshot list for {Repository}: {Error}", repository, snapshotsResponse.ElasticsearchServerError);
            return Array.Empty<string>();
        }

        return (snapshotsResponse.Snapshots ?? []).Select(s => s.Snapshot).OfType<string>().ToList();
    }

    public async Task<ICollection<string>> GetIndexListAsync()
    {
        // Note: ResolveIndexAsync sends a body in ES 9.x client which ES rejects; use GetAsync instead.
        var response = await _client.Indices.GetAsync(Indices.All, d => d.LimitToNamesAndAliases().IgnoreUnavailable()).AnyContext();
        _logger.LogRequest(response);
        if (!response.IsValidResponse || response.Indices is null)
        {
            _logger.LogWarning("Failed to get index list: {Error}", response.ElasticsearchServerError);
            return Array.Empty<string>();
        }

        return response.Indices.Keys.Select(k => k.ToString()).ToList();
    }

    /// <summary>
    /// Waits for an Elasticsearch task to complete, polling at intervals until completion or timeout.
    /// </summary>
    /// <param name="taskId">The task ID to wait for (format: "nodeId:taskId").</param>
    /// <param name="maxWaitTime">Maximum time to wait before returning false. Defaults to 5 minutes.</param>
    /// <param name="waitInterval">Interval between polls. Defaults to 2 seconds.</param>
    /// <returns>
    /// True if the task completed successfully; false if it timed out, ended with an error, was canceled or reported
    /// failures for single documents.
    /// </returns>
    public async Task<bool> WaitForTaskAsync(string taskId, TimeSpan? maxWaitTime = null, TimeSpan? waitInterval = null)
    {
        if (String.IsNullOrEmpty(taskId))
            return false;

        var maxWait = maxWaitTime ?? TimeSpan.FromMinutes(5);
        var interval = waitInterval ?? TimeSpan.FromSeconds(2);
        var started = _timeProvider.GetUtcNow();

        while (_timeProvider.GetUtcNow() - started < maxWait)
        {
            var getTaskResponse = await _client.Tasks.GetAsync(taskId).AnyContext();
            _logger.LogRequest(getTaskResponse);

            if (!getTaskResponse.IsValidResponse)
                return false;

            if (getTaskResponse.Completed)
                return getTaskResponse.Error is null && !HasFailuresOrWasCanceled(getTaskResponse.Response);

            await Task.Delay(interval, _timeProvider).AnyContext();
        }

        _logger.LogWarning("Timed out waiting for task {TaskId} after {MaxWaitTime}", taskId, maxWait);
        return false;
    }

    private static bool HasFailuresOrWasCanceled(object? taskResponse)
    {
        // Deserialized as JsonElement or IDictionary<string, object> depending on serializer config.
        var response = taskResponse as JsonElement? ?? JsonSerializer.SerializeToElement(taskResponse);
        if (response.ValueKind is not JsonValueKind.Object)
            return false;

        return response.TryGetProperty("canceled", out _)
            || response.TryGetProperty("failures", out var failures) && failures.ValueKind is JsonValueKind.Array && failures.GetArrayLength() > 0;
    }

    /// <summary>
    /// Waits until no snapshots are in progress, polling at intervals.
    /// </summary>
    /// <param name="repository">The snapshot repository to check.</param>
    /// <param name="maxWaitTime">Maximum time to wait. Defaults to 30 minutes.</param>
    /// <param name="waitInterval">Interval between polls. Defaults to 5 seconds.</param>
    /// <returns>True if safe to snapshot; false if timed out.</returns>
    public async Task<bool> WaitForSafeToSnapshotAsync(string repository, TimeSpan? maxWaitTime = null, TimeSpan? waitInterval = null)
    {
        var maxWait = maxWaitTime ?? TimeSpan.FromMinutes(30);
        var interval = waitInterval ?? TimeSpan.FromSeconds(5);
        var started = _timeProvider.GetUtcNow();

        while (_timeProvider.GetUtcNow() - started < maxWait)
        {
            bool inProgress = await SnapshotInProgressAsync(repository).AnyContext();
            if (!inProgress)
                return true;

            _logger.LogDebug("Snapshot in progress for repository {Repository}; waiting {Interval}...", repository, interval);
            await Task.Delay(interval, _timeProvider).AnyContext();
        }

        _logger.LogWarning("Timed out waiting for safe snapshot window after {MaxWaitTime}", maxWait);
        return false;
    }

    /// <summary>
    /// Creates a snapshot and waits up to two hours for it to end.
    /// </summary>
    /// <param name="options">The repository, the snapshot name and the indexes to include.</param>
    /// <returns>True if the snapshot ended as <c>SUCCESS</c>; false if it could not be created, ended in any other state, is missing or did not end in time.</returns>
    public async Task<bool> CreateSnapshotAsync(CreateSnapshotOptions options)
    {
        if (String.IsNullOrEmpty(options.Name))
            options.Name = _timeProvider.GetUtcNow().UtcDateTime.ToString("'" + options.Repository + "-'yyyy-MM-dd-HH-mm");

        bool repoExists = await SnapshotRepositoryExistsAsync(options.Repository).AnyContext();
        if (!repoExists)
            throw new RepositoryException($"Snapshot repository '{options.Repository}' does not exist.");

        bool safe = await WaitForSafeToSnapshotAsync(options.Repository).AnyContext();
        if (!safe)
            throw new RepositoryException($"Timed out waiting for a safe window to create snapshot in repository '{options.Repository}'.");

        var snapshotResponse = await _client.Snapshot.CreateAsync(options.Repository, options.Name, s => s
            .Indices(options.Indices != null ? Indices.Parse(String.Join(",", options.Indices)) : Indices.All)
            .WaitForCompletion(false)
            .IgnoreUnavailable(options.IgnoreUnavailable)
            .IncludeGlobalState(options.IncludeGlobalState)
        ).AnyContext();
        _logger.LogRequest(snapshotResponse);

        if (!snapshotResponse.IsValidResponse)
        {
            _logger.LogError("Failed to create snapshot '{SnapshotName}' in repository '{Repository}'", options.Name, options.Repository);
            return false;
        }

        string? state = null;
        var startedUtc = _timeProvider.GetUtcNow();
        while (state is null or "IN_PROGRESS" && _timeProvider.GetUtcNow() - startedUtc < TimeSpan.FromHours(2))
        {
            var stateResponse = await _client.Snapshot.GetAsync(options.Repository, options.Name, d => d.RequestConfiguration(r => r.ThrowExceptions(false))).AnyContext();
            _logger.LogRequest(stateResponse);
            if (stateResponse.IsValidResponse)
                state = stateResponse.Snapshots?.FirstOrDefault()?.State;
            else if (stateResponse.ApiCallDetails.HttpStatusCode is 404)
                state = "MISSING";

            if (state is null or "IN_PROGRESS")
                await Task.Delay(TimeSpan.FromSeconds(5), _timeProvider).AnyContext();
        }

        if (state is "SUCCESS")
            return true;

        _logger.LogError("Snapshot '{SnapshotName}' in repository '{Repository}' did not succeed, last known state: {State}", options.Name, options.Repository, state ?? "unknown");
        return false;
    }

    /// <summary>
    /// Deletes the specified snapshots using the configured resilience policy.
    /// </summary>
    /// <param name="repository">The snapshot repository.</param>
    /// <param name="snapshots">The snapshot names to delete.</param>
    /// <returns>True if all snapshots were deleted; false if any deletion failed after retries.</returns>
    public async Task<bool> DeleteSnapshotsAsync(string repository, ICollection<string> snapshots)
    {
        if (snapshots == null || snapshots.Count == 0)
            return true;

        bool allSucceeded = true;

        foreach (var snapshot in snapshots)
        {
            try
            {
                await _resiliencePolicy.ExecuteAsync(async _ =>
                {
                    var response = await _client.Snapshot.DeleteAsync(repository, snapshot).AnyContext();
                    _logger.LogRequest(response);

                    if (!response.IsValidResponse)
                        throw response.OriginalException() ?? new ApplicationException($"Failed to delete snapshot '{snapshot}'");
                }).AnyContext();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to delete snapshot '{Snapshot}'", snapshot);
                allSucceeded = false;
            }
        }

        return allSucceeded;
    }

    /// <summary>
    /// Deletes the specified indices using the configured resilience policy.
    /// </summary>
    /// <param name="indices">The index names to delete.</param>
    /// <returns>True if all indices were deleted; false if deletion failed after retries.</returns>
    public async Task<bool> DeleteIndicesAsync(ICollection<string> indices)
    {
        if (indices == null || indices.Count == 0)
            return true;

        try
        {
            await _resiliencePolicy.ExecuteAsync(async _ =>
            {
                var response = await _client.Indices.DeleteAsync(Indices.Parse(String.Join(",", indices))).AnyContext();
                _logger.LogRequest(response);

                if (!response.IsValidResponse)
                    throw response.OriginalException() ?? new ApplicationException($"Failed to delete indices [{String.Join(", ", indices)}]");
            }).AnyContext();

            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to delete indices [{Indices}]", String.Join(", ", indices));
            return false;
        }
    }
}

public delegate DateTime? ExtractDateFunc(string name);

public record CreateSnapshotOptions
{
    public required string Repository { get; init; }
    public string? Name { get; set; }
    public ICollection<string>? Indices { get; init; }
    public bool IgnoreUnavailable { get; init; } = false;
    public bool IncludeGlobalState { get; init; } = true;
}
