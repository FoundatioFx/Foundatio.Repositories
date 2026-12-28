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

    /// <summary>
    /// Deletes the expired snapshots of every repository.
    /// </summary>
    /// <returns>
    /// Success when every expired snapshot is gone or there was nothing to delete. Failed when a repository could not
    /// be listed or a snapshot could not be deleted; the other repositories and snapshots are tried first. Cancelled
    /// when a repository is not configured and nothing else failed.
    /// </returns>
    public virtual async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Starting snapshot cleanup...");
        if (_repositories.Count == 0)
            _repositories.Add(new RepositoryMaxAge { Name = "data", MaxAge = TimeSpan.FromDays(3) });

        // need retries, need check for snapshot running, use cat for snapshot names
        var failedRepositories = new List<string>();
        var missingRepositories = new List<string>();
        foreach (var repo in _repositories)
        {
            var outcome = await DeleteOldSnapshotsAsync(repo.Name, repo.MaxAge, cancellationToken).AnyContext();
            if (outcome is CleanupOutcome.Failed)
                failedRepositories.Add(repo.Name);
            else if (outcome is CleanupOutcome.RepositoryMissing)
                missingRepositories.Add(repo.Name);
        }

        _logger.LogInformation("Finished snapshot cleanup");
        if (failedRepositories.Count > 0)
            return JobResult.FailedWithMessage($"Failed to clean up snapshots in {String.Join(", ", failedRepositories)}.");

        if (missingRepositories.Count > 0)
            return JobResult.CancelledWithMessage($"Snapshot repository {String.Join(", ", missingRepositories)} has not been configured.");

        return JobResult.Success;
    }

    private async Task<CleanupOutcome> DeleteOldSnapshotsAsync(string repo, TimeSpan maxAge, CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();
        var result = await _client.Snapshot.GetAsync(
            repo,
            "_all",
            d => d.RequestConfiguration(r =>
                r.RequestTimeout(TimeSpan.FromMinutes(5)).ThrowExceptions(false)), cancellationToken).AnyContext();
        sw.Stop();
        _logger.LogRequest(result);

        var snapshots = new List<SnapshotDate>();
        if (result.IsValidResponse && result.Snapshots != null)
        {
            snapshots = result.Snapshots
                .Where(r => !String.Equals(r.State, "IN_PROGRESS"))
                .Select(r => new SnapshotDate { Name = r.Snapshot, Date = r.EndTime.HasValue ? r.EndTime.Value.UtcDateTime : DateTime.MinValue })
                .ToList();
        }

        if (result.IsValidResponse)
            _logger.LogInformation("Retrieved list of {SnapshotCount} snapshots from {Repo} in {Duration:g}", snapshots.Count, repo, sw.Elapsed);
        else
        {
            // The client reports a request canceled by a shutdown as a failed response.
            cancellationToken.ThrowIfCancellationRequested();
            if (result.ApiCallDetails.HttpStatusCode is 404)
            {
                _logger.LogWarning("Snapshot repository {Repo} has not been configured", repo);
                return CleanupOutcome.RepositoryMissing;
            }

            _logger.LogErrorRequest(result, "Failed to retrieve list of snapshots from {Repo} in {Duration:g}", repo, sw.Elapsed);
            return CleanupOutcome.Failed;
        }

        if (snapshots.Count == 0)
            return CleanupOutcome.Completed;

        var oldestValidSnapshot = _timeProvider.GetUtcNow().UtcDateTime.Subtract(maxAge);
        var snapshotsToDelete = snapshots.Where(r => r.Date.IsBefore(oldestValidSnapshot)).OrderBy(s => s.Date).ToList();
        if (snapshotsToDelete.Count == 0)
            return CleanupOutcome.Completed;

        // log that we are seeing snapshots that should have been deleted already
        var oldSnapshots = snapshots.Where(s => s.Date < oldestValidSnapshot.AddDays(-1)).Select(s => s.Name).ToList();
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
                        // Elasticsearch deletes nothing if one snapshot of the request is missing, so delete them one by one.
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
        return success ? CleanupOutcome.Completed : CleanupOutcome.Failed;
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

    private enum CleanupOutcome
    {
        Completed,
        Failed,
        RepositoryMissing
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
        public DateTime Date { get; init; }
    }
}

