using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Snapshot;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Resilience;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch.Jobs;

/// <summary>
/// Creates a snapshot of the included indexes and waits up to an hour for it to end. The run succeeds only when the
/// snapshot ends as <c>SUCCESS</c>. It fails when the snapshot ends in any other state, is missing or does not end in
/// time. It is cancelled when the repository is not configured, when another instance holds the snapshot lock, or
/// when the host shuts down during the run.
/// </summary>
public class SnapshotJob : IJob
{
    protected readonly ElasticsearchClient _client;
    protected readonly ILockProvider _lockProvider;
    protected readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    protected readonly IResiliencePolicy _resiliencePolicy;
    protected readonly TimeProvider _timeProvider;
    protected readonly ILogger _logger;

    public SnapshotJob(ElasticsearchClient client, ILockProvider lockProvider, TimeProvider timeProvider, ILoggerFactory loggerFactory) : this(client, lockProvider, timeProvider, new ResiliencePolicyProvider(), loggerFactory)
    {
    }

    public SnapshotJob(ElasticsearchClient client, ILockProvider lockProvider, TimeProvider timeProvider, IResiliencePolicyProvider resiliencePolicyProvider, ILoggerFactory loggerFactory)
    {
        _client = client;
        _lockProvider = lockProvider;
        _resiliencePolicyProvider = resiliencePolicyProvider ?? new ResiliencePolicyProvider();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = loggerFactory?.CreateLogger(GetType()) ?? NullLogger.Instance;

        _resiliencePolicy = _resiliencePolicyProvider.GetPolicy<SnapshotJob, IJob>(fallback => fallback.WithMaxAttempts(5).WithDelay(TimeSpan.Zero), _logger, _timeProvider);
    }

    public virtual async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        GetRepositoryResponse hasSnapshotRepositoryResponse;
        try
        {
            hasSnapshotRepositoryResponse = await _client.Snapshot.GetRepositoryAsync(r => r.Name(Repository), cancellationToken).AnyContext();
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        _logger.LogRequest(hasSnapshotRepositoryResponse);
        if (!hasSnapshotRepositoryResponse.IsValidResponse)
        {
            // The client reports a request canceled by a shutdown as a failed response.
            cancellationToken.ThrowIfCancellationRequested();
            if (hasSnapshotRepositoryResponse.ApiCallDetails.HttpStatusCode == 404)
                return JobResult.CancelledWithMessage($"Snapshot repository {Repository} has not been configured.");

            return JobResult.FromException(hasSnapshotRepositoryResponse.OriginalException()!, hasSnapshotRepositoryResponse.GetErrorMessage());
        }

        string snapshotName = _timeProvider.GetUtcNow().UtcDateTime.ToString("'" + Repository + "-'yyyy-MM-dd-HH-mm");
        _logger.LogInformation("Starting {Repository} snapshot {SnapshotName}...", Repository, snapshotName);

        string? state = null;
        using var lockCancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        lockCancellationTokenSource.CancelAfter(TimeSpan.FromMinutes(30));
        bool gotLock = await _lockProvider.TryUsingAsync("es-snapshot", async _ =>
        {
            var sw = Stopwatch.StartNew();
            var started = _timeProvider.GetUtcNow();
            var result = await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                CreateSnapshotResponse response;
                try
                {
                    response = await _client.Snapshot.CreateAsync(
                        Repository,
                        snapshotName,
                        d => d
                            .Indices(IncludedIndexes.Count > 0 ? String.Join(",", IncludedIndexes) : "*")
                            .IgnoreUnavailable(true)
                            .IncludeGlobalState(false)
                            .WaitForCompletion(false)
                        , ct).AnyContext();
                }
                catch (Exception) when (cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(cancellationToken);
                }

                _logger.LogRequest(response);
                cancellationToken.ThrowIfCancellationRequested();

                // 400 means the snapshot already exists
                if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode != 400)
                    throw new RepositoryException(response.GetErrorMessage("Snapshot failed"), response.OriginalException());

                return response;
            }, cancellationToken).AnyContext();

            _logger.LogTrace("Started snapshot {SnapshotName} in {Repository}: httpstatus={StatusCode}", snapshotName, Repository, result.ApiCallDetails?.HttpStatusCode);

            while (true)
            {
                await Task.Delay(TimeSpan.FromSeconds(10), _timeProvider, cancellationToken).AnyContext();

                // The status API reports a partial snapshot as SUCCESS, so get the snapshot itself.
                var snapshot = await _client.Snapshot.GetAsync(Repository, snapshotName, d => d.RequestConfiguration(r => r.ThrowExceptions(false)), cancellationToken).AnyContext();
                _logger.LogRequest(snapshot);
                if (snapshot.IsValidResponse)
                    state = snapshot.Snapshots?.FirstOrDefault()?.State;
                else if (snapshot.ApiCallDetails.HttpStatusCode is 404)
                    state = "MISSING";

                if (state is not null and not "IN_PROGRESS")
                    break;

                // max time to wait for a snapshot to complete
                if (_timeProvider.GetUtcNow() - started > TimeSpan.FromHours(1))
                {
                    _logger.LogError("Timed out waiting for snapshot {SnapshotName} in {Repository}", snapshotName, Repository);
                    break;
                }
            }

            sw.Stop();

            if (state is "SUCCESS")
                await OnSuccess(snapshotName, sw.Elapsed).AnyContext();
            else
                await OnFailure(snapshotName, result, sw.Elapsed).AnyContext();
        }, TimeSpan.FromHours(1), lockCancellationTokenSource.Token).AnyContext();

        if (!gotLock)
            return JobResult.CancelledWithMessage($"Unable to acquire the lock to create snapshot {snapshotName} in {Repository}.");

        return state is "SUCCESS" ? JobResult.Success : JobResult.FailedWithMessage($"Snapshot {snapshotName} in {Repository} did not succeed, last known state: {state ?? "unknown"}.");
    }

    public virtual Task OnSuccess(string snapshotName, TimeSpan duration)
    {
        _logger.LogInformation("Completed snapshot \"{SnapshotName}\" in \"{Repository}\" in {Duration:g}", snapshotName, Repository, duration);
        return Task.CompletedTask;
    }

    public virtual Task OnFailure(string snapshotName, CreateSnapshotResponse response, TimeSpan duration)
    {
        _logger.LogErrorRequest(response, "Failed snapshot {SnapshotName} in {Repository} after {Duration:g}", snapshotName, Repository, duration);
        return Task.CompletedTask;
    }

    protected string Repository { get; set; } = "data";
    protected ICollection<string> IncludedIndexes { get; } = new List<string>();
}
