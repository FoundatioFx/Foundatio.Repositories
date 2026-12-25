using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Snapshot;
using Exceptionless.DateTimeExtensions;
using Foundatio.Jobs;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Extensions;
using Foundatio.Resilience;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch.Jobs;

/// <summary>
/// Deletes the snapshots that are older than the maximum age of their repository. The newest successful snapshot in
/// each repository is always kept, however old it is, because every newer backup may have failed.
/// </summary>
public class CleanupSnapshotJob : IJob
{
    protected readonly ElasticsearchClient _client;
    protected readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    protected readonly IResiliencePolicy _resiliencePolicy;
    protected readonly TimeProvider _timeProvider;
    protected readonly ILogger _logger;
    private readonly ICollection<RepositoryMaxAge> _repositories = new List<RepositoryMaxAge>();

    public CleanupSnapshotJob(ElasticsearchClient client, ILoggerFactory loggerFactory) : this(client, TimeProvider.System, new ResiliencePolicyProvider(), loggerFactory)
    {
    }

    public CleanupSnapshotJob(ElasticsearchClient client, TimeProvider timeProvider, ILoggerFactory loggerFactory)
        : this(client, timeProvider, new ResiliencePolicyProvider(), loggerFactory)
    {
    }

    public CleanupSnapshotJob(ElasticsearchClient client, TimeProvider timeProvider, IResiliencePolicyProvider resiliencePolicyProvider, ILoggerFactory loggerFactory)
    {
        _client = client;
        _resiliencePolicyProvider = resiliencePolicyProvider;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = loggerFactory?.CreateLogger(GetType()) ?? NullLogger.Instance;

        _resiliencePolicy = _resiliencePolicyProvider.GetPolicy<CleanupSnapshotJob, IJob>(fallback => fallback.WithMaxAttempts(5).WithDelay(TimeSpan.Zero), _logger, _timeProvider);
    }

    public void AddRepository(string name, TimeSpan maxAge)
    {
        _repositories.Add(new RepositoryMaxAge { Name = name, MaxAge = maxAge });
    }

    public virtual async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Starting snapshot cleanup...");
        if (_repositories.Count == 0)
            _repositories.Add(new RepositoryMaxAge { Name = "data", MaxAge = TimeSpan.FromDays(3) });

        // need retries, need check for snapshot running, use cat for snapshot names
        var failedRepositories = new List<string>();
        foreach (var repo in _repositories)
        {
            if (!await DeleteOldSnapshotsAsync(repo.Name, repo.MaxAge, cancellationToken).AnyContext())
                failedRepositories.Add(repo.Name);
        }

        _logger.LogInformation("Finished snapshot cleanup");
        return failedRepositories.Count is 0 ? JobResult.Success : JobResult.FailedWithMessage($"Failed to clean up snapshots in {String.Join(", ", failedRepositories)}");
    }

    private async Task<bool> DeleteOldSnapshotsAsync(string repo, TimeSpan maxAge, CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();
        GetSnapshotResponse result;
        try
        {
            result = await _client.Snapshot.GetAsync(
                repo,
                "_all",
                d => d.RequestConfiguration(r =>
                    r.RequestTimeout(TimeSpan.FromMinutes(5))), cancellationToken).AnyContext();
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogErrorRequest(ex, null, "Failed to retrieve list of snapshots from {Repo} in {Duration:g}", repo, sw.Elapsed);
            return false;
        }
        sw.Stop();
        _logger.LogRequest(result);

        var snapshots = new List<SnapshotDate>();
        if (result.IsValidResponse && result.Snapshots != null)
        {
            snapshots = result.Snapshots
                .Where(r => !String.Equals(r.State, "IN_PROGRESS"))
                .Select(r => new SnapshotDate { Name = r.Snapshot, State = r.State, Date = r.EndTime.HasValue ? r.EndTime.Value.UtcDateTime : DateTime.MinValue })
                .ToList();
        }

        if (result.IsValidResponse)
            _logger.LogInformation("Retrieved list of {SnapshotCount} snapshots from {Repo} in {Duration:g}", snapshots.Count, repo, sw.Elapsed);
        else
        {
            // The client reports a request canceled by a shutdown as a failed response.
            cancellationToken.ThrowIfCancellationRequested();
            _logger.LogErrorRequest(result, "Failed to retrieve list of snapshots from {Repo} in {Duration:g}", repo, sw.Elapsed);
            return false;
        }

        if (snapshots.Count == 0)
            return true;

        var oldestValidSnapshot = _timeProvider.GetUtcNow().UtcDateTime.Subtract(maxAge);
        var snapshotsToDelete = snapshots.Where(r => r.Date.IsBefore(oldestValidSnapshot)).OrderBy(s => s.Date).ToList();

        var newestSuccessfulSnapshot = snapshots.Where(s => s.State is "SUCCESS").MaxBy(s => s.Date);
        if (newestSuccessfulSnapshot is not null && snapshotsToDelete.Remove(newestSuccessfulSnapshot))
            _logger.LogWarning("Keeping snapshot {SnapshotName} in {Repo} although it is too old, because no newer snapshot succeeded", newestSuccessfulSnapshot.Name, repo);

        if (snapshotsToDelete.Count == 0)
            return true;

        // log that we are seeing snapshots that should have been deleted already
        var oldSnapshots = snapshotsToDelete.Where(s => s.Date < oldestValidSnapshot.AddDays(-1)).Select(s => s.Name).ToList();
        if (oldSnapshots.Count > 0)
            _logger.LogError("Found old snapshots that should have been deleted: {SnapShots}", String.Join(", ", oldSnapshots));

        _logger.LogInformation("Selected {SnapshotCount} snapshots for deletion", snapshotsToDelete.Count);

        bool success = true;
        bool shouldContinue = true;
        int batchSize = snapshotsToDelete.Count > 10 ? 25 : 1;
        int batch = 0;
        var batches = new Queue<SnapshotDate[]>(snapshotsToDelete.Chunk(batchSize));
        while (batches.TryDequeue(out var snapshotBatch))
        {
            if (!shouldContinue)
            {
                _logger.LogInformation("Stopped deleted snapshots");
                break;
            }

            batch++;
            int snapshotCount = snapshotBatch.Count();
            string snapshotNames = String.Join(",", snapshotBatch.Select(s => s.Name));

            try
            {
                sw.Restart();

                await _resiliencePolicy.ExecuteAsync(async pct =>
                {
                    _logger.LogInformation("Deleting {SnapshotCount} expired snapshot(s) from {Repo}: {SnapshotNames}", snapshotCount, repo, snapshotNames);

                    var response = await _client.Snapshot.DeleteAsync(repo, snapshotNames, r => r.RequestConfiguration(c => c.RequestTimeout(TimeSpan.FromMinutes(5)).ThrowExceptions(false)), cancellationToken: pct).AnyContext();
                    _logger.LogRequest(response);

                    if (response.IsValidResponse)
                    {
                        await OnSnapshotDeleted(snapshotNames, sw.Elapsed).AnyContext();
                    }
                    else if (response.ApiCallDetails.HttpStatusCode is 404 && snapshotCount is 1)
                    {
                        // Another instance or an earlier attempt can delete the snapshot first.
                        _logger.LogInformation("Snapshot {SnapshotName} was already deleted from {Repo}", snapshotNames, repo);
                    }
                    else if (response.ApiCallDetails.HttpStatusCode is 404)
                    {
                        // Elasticsearch deletes nothing if one snapshot is missing, so delete them one by one.
                        foreach (var snapshot in snapshotBatch)
                            batches.Enqueue([snapshot]);
                    }
                    else
                    {
                        // The client reports a request canceled by a shutdown as a failed response. Don't check pct: a policy timeout cancels it too.
                        cancellationToken.ThrowIfCancellationRequested();
                        shouldContinue = await OnSnapshotDeleteFailure(snapshotNames, sw.Elapsed, response, null).AnyContext();
                        if (shouldContinue)
                            throw response.OriginalException() ?? new ApplicationException($"Failed deleting snapshot(s) \"{snapshotNames}\"");

                        success = false;
                    }
                }, cancellationToken).AnyContext();
                sw.Stop();
            }
            catch (Exception ex)
            {
                sw.Stop();
                cancellationToken.ThrowIfCancellationRequested();
                success = false;
                shouldContinue = await OnSnapshotDeleteFailure(snapshotNames, sw.Elapsed, null, ex).AnyContext();
            }
        }

        await OnCompleted().AnyContext();
        return success;
    }

    public virtual Task OnSnapshotDeleted(string snapshotName, TimeSpan duration)
    {
        _logger.LogInformation("Completed delete snapshot(s) {SnapshotName} in {Duration:g}", snapshotName, duration);
        return Task.CompletedTask;
    }

    public virtual Task<bool> OnSnapshotDeleteFailure(string snapshotName, TimeSpan duration, DeleteSnapshotResponse? response, Exception? ex)
    {
        _logger.LogErrorRequest(ex, response, "Failed to delete snapshot(s) {SnapshotName} after {Duration:g}", snapshotName, duration);
        return Task.FromResult(true);
    }

    public virtual Task OnCompleted()
    {
        return Task.CompletedTask;
    }

    [DebuggerDisplay("{Name}")]
    private record RepositoryMaxAge
    {
        public required string Name { get; init; }
        public TimeSpan MaxAge { get; init; }
    }

    [DebuggerDisplay("{Name} ({Date})")]
    private record SnapshotDate
    {
        public required string Name { get; init; }
        public string? State { get; init; }
        public DateTime Date { get; init; }
    }
}

