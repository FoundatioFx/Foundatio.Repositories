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
/// Deletes the snapshots that are older than the maximum age of their repository. The newest successful snapshot of a
/// repository is kept however old it is, because every newer backup may have failed. A repository without a
/// successful snapshot keeps its newest partial one.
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
        foreach (var repo in _repositories)
            await DeleteOldSnapshotsAsync(repo.Name, repo.MaxAge, cancellationToken).AnyContext();

        _logger.LogInformation("Finished snapshot cleanup");
        return JobResult.Success;
    }

    private async Task DeleteOldSnapshotsAsync(string repo, TimeSpan maxAge, CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();
        var result = await _client.Snapshot.GetAsync(
            repo,
            "_all",
            d => d.RequestConfiguration(r =>
                r.RequestTimeout(TimeSpan.FromMinutes(5))), cancellationToken).AnyContext();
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
            _logger.LogErrorRequest(result, "Failed to retrieve list of snapshots from {Repo} in {Duration:g}", repo, sw.Elapsed);

        if (snapshots.Count == 0)
            return;

        var oldestValidSnapshot = _timeProvider.GetUtcNow().UtcDateTime.Subtract(maxAge);
        var snapshotsToDelete = snapshots.Where(r => r.Date.IsBefore(oldestValidSnapshot)).OrderBy(s => s.Date).ToList();

        // A partial snapshot can still restore the shards it holds, so it is the best backup when none succeeded.
        var snapshotToKeep = snapshots.Where(s => s.State is "SUCCESS").MaxBy(s => s.Date)
            ?? snapshots.Where(s => s.State is "PARTIAL").MaxBy(s => s.Date);
        if (snapshotToKeep is not null && snapshotsToDelete.Remove(snapshotToKeep))
            _logger.LogWarning("Keeping {SnapshotState} snapshot {SnapshotName} in {Repo} past its maximum age of {MaxAge:g}, because no newer snapshot succeeded", snapshotToKeep.State, snapshotToKeep.Name, repo, maxAge);

        if (snapshotsToDelete.Count == 0)
            return;

        // log that we are seeing snapshots that should have been deleted already
        var oldSnapshots = snapshotsToDelete.Where(s => s.Date < oldestValidSnapshot.AddDays(-1)).Select(s => s.Name).ToList();
        if (oldSnapshots.Count > 0)
            _logger.LogError("Found old snapshots that should have been deleted: {SnapShots}", String.Join(", ", oldSnapshots));

        _logger.LogInformation("Selected {SnapshotCount} snapshots for deletion", snapshotsToDelete.Count);

        bool shouldContinue = true;
        int batchSize = snapshotsToDelete.Count > 10 ? 25 : 1;
        int batch = 0;
        foreach (var snapshotBatch in snapshotsToDelete.Chunk(batchSize))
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

                    var response = await _client.Snapshot.DeleteAsync(repo, snapshotNames, r => r.RequestConfiguration(c => c.RequestTimeout(TimeSpan.FromMinutes(5))), cancellationToken: pct).AnyContext();
                    _logger.LogRequest(response);

                    if (response.IsValidResponse)
                    {
                        await OnSnapshotDeleted(snapshotNames, sw.Elapsed).AnyContext();
                    }
                    else
                    {
                        shouldContinue = await OnSnapshotDeleteFailure(snapshotNames, sw.Elapsed, response, null).AnyContext();
                        if (shouldContinue)
                            throw response.OriginalException() ?? new ApplicationException($"Failed deleting snapshot(s) \"{snapshotNames}\"");
                    }
                }, cancellationToken).AnyContext();
                sw.Stop();
            }
            catch (Exception ex)
            {
                sw.Stop();
                shouldContinue = await OnSnapshotDeleteFailure(snapshotNames, sw.Elapsed, null, ex).AnyContext();
            }
        }

        await OnCompleted().AnyContext();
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

