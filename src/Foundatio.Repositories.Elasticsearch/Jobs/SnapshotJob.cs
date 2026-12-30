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
        var hasSnapshotRepositoryResponse = await _client.Snapshot.GetRepositoryAsync(r => r.Name(Repository), cancellationToken);
        _logger.LogRequest(hasSnapshotRepositoryResponse);
        if (!hasSnapshotRepositoryResponse.IsValidResponse)
        {
            if (hasSnapshotRepositoryResponse.ApiCallDetails.HttpStatusCode == 404)
                return JobResult.CancelledWithMessage($"Snapshot repository {Repository} has not been configured.");

            return JobResult.FromException(hasSnapshotRepositoryResponse.OriginalException()!, hasSnapshotRepositoryResponse.GetErrorMessage());
        }

        string snapshotName = _timeProvider.GetUtcNow().UtcDateTime.ToString("'" + Repository + "-'yyyy-MM-dd-HH-mm");
        using var snapshotScope = _logger.BeginScope(s => s.Property("Repository", Repository).Property("SnapshotName", snapshotName));
        _logger.LogInformation("Starting {Repository} snapshot {SnapshotName}...", Repository, snapshotName);

        await _lockProvider.TryUsingAsync("es-snapshot", async lockCancellationToken =>
        {
            var sw = Stopwatch.StartNew();
            using var linkedCancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lockCancellationToken);
            var result = await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                var response = await _client.Snapshot.CreateAsync(
                    Repository,
                    snapshotName,
                    d => d
                        .Indices(IncludedIndexes.Count > 0 ? String.Join(",", IncludedIndexes) : "*")
                        .IgnoreUnavailable(true)
                        .IncludeGlobalState(false)
                        .WaitForCompletion(false)
                    , ct).AnyContext();
                _logger.LogRequest(response);

                // 400 means the snapshot already exists
                if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode != 400)
                    throw new RepositoryException(response.GetErrorMessage("Snapshot failed"), response.OriginalException());

                return response;
            }, linkedCancellationTokenSource.Token).AnyContext();

            _logger.LogTrace("Started snapshot {SnapshotName} in {Repository}: httpstatus={StatusCode}", snapshotName, Repository, result.ApiCallDetails?.HttpStatusCode);

            bool success = false;
            do
            {
                await Task.Delay(TimeSpan.FromSeconds(10), linkedCancellationTokenSource.Token).AnyContext();

                var status = await _client.Snapshot.StatusAsync(s => s.Snapshot(snapshotName).Repository(Repository), linkedCancellationTokenSource.Token).AnyContext();
                _logger.LogRequest(status);
                if (status.IsValidResponse && status.Snapshots.Count > 0)
                {
                    string state = status.Snapshots.First().State;
                    if (state.Equals("SUCCESS", StringComparison.OrdinalIgnoreCase))
                    {
                        success = true;
                        break;
                    }

                    if (state.Equals("FAILED", StringComparison.OrdinalIgnoreCase) || state.Equals("ABORTED", StringComparison.OrdinalIgnoreCase) || state.Equals("MISSING", StringComparison.OrdinalIgnoreCase))
                        break;
                }

                // max time to wait for a snapshot to complete
                if (sw.Elapsed > TimeSpan.FromHours(1))
                {
                    _logger.LogError("Timed out waiting for snapshot {SnapshotName} in {Repository}", snapshotName, Repository);
                    break;
                }
            } while (!linkedCancellationTokenSource.IsCancellationRequested);
            sw.Stop();

            if (success)
                await OnSuccess(snapshotName, sw.Elapsed).AnyContext();
            else
                await OnFailure(snapshotName, result, sw.Elapsed).AnyContext();
        }, TimeSpan.FromMinutes(30), TimeSpan.FromMinutes(30)).AnyContext();

        return JobResult.Success;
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
