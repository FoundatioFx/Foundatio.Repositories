using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Snapshot;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Xunit;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Runs <see cref="CleanupIndexesJob"/> and <see cref="CleanupSnapshotJob"/> against a server that lists three expired
/// indexes or snapshots.
/// </summary>
public sealed class CleanupJobTests : TestWithLoggingBase
{
    private int _deleteFailures;
    private bool _completed;
    private bool _stopOnDeleteFailure;

    public CleanupJobTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenShutdownInterruptsDelete_StopsAndReturnsCancelled(bool cleanupSnapshots, bool throwExceptions)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new CleanupHandler { OnDelete = requestCancellationToken => ShutDownDuringRequestAsync(shutdown, requestCancellationToken) };
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(1, handler.DeleteCount);
        Assert.Equal(0, _deleteFailures);
        Assert.False(_completed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenShutdownInterruptsListing_ReturnsCancelled(bool cleanupSnapshots, bool throwExceptions)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new CleanupHandler { OnList = requestCancellationToken => ShutDownDuringRequestAsync(shutdown, requestCancellationToken) };
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(0, handler.DeleteCount);
    }

    [Fact]
    public async Task RunAsync_WhenShutdownInterruptsWaitingForLock_ReturnsCancelled()
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new CleanupHandler();
        var job = CreateJob(cleanupSnapshots: false, handler, throwExceptions: false, new LockHeldUntilShutdown(shutdown));

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(0, handler.DeleteCount);
        Assert.False(_completed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenDeleteTimesOut_ReportsFailureAndContinues(bool cleanupSnapshots)
    {
        // Arrange. Guard, passes without the change: a request that times out is not a shutdown.
        var handler = new CleanupHandler { OnDelete = _ => throw new TaskCanceledException("The request timed out.") };
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions: false);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.False(result.IsCancelled);
        Assert.True(_deleteFailures >= 3);
        Assert.True(_completed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenSnapshotListingFails_ReturnsFailedAfterCleaningOtherRepositories(bool throwExceptions)
    {
        // Arrange
        var handler = new CleanupHandler { Refuse = request => IsListingOf(request, "first") ? HttpStatusCode.InternalServerError : null };
        var job = CreateSnapshotJob(handler, throwExceptions, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Empty(handler.RemainingSnapshots);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenSnapshotRepositoryIsMissing_ReturnsCancelledAfterCleaningOtherRepositories(bool throwExceptions)
    {
        // Arrange
        var handler = new CleanupHandler { Refuse = request => IsListingOf(request, "first") ? HttpStatusCode.NotFound : null };
        var job = CreateSnapshotJob(handler, throwExceptions, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.False(result.IsSuccess);
        Assert.Empty(handler.RemainingSnapshots);
    }

    [Fact]
    public async Task RunAsync_WhenOneSnapshotRepositoryIsMissingAndAnotherFails_ReturnsFailed()
    {
        // Arrange
        var handler = new CleanupHandler
        {
            Refuse = request => IsListingOf(request, "first") ? HttpStatusCode.NotFound : IsListingOf(request, "second") ? HttpStatusCode.InternalServerError : null
        };
        var job = CreateSnapshotJob(handler, throwExceptions: false, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
    }

    [Fact]
    public async Task RunAsync_WhenOneSnapshotDeleteFails_ReturnsFailedAfterDeletingTheOthers()
    {
        // Arrange
        var handler = new CleanupHandler { Refuse = request => IsDeleteOf(request, "snapshot-2") ? HttpStatusCode.InternalServerError : null };
        var job = CreateSnapshotJob(handler, throwExceptions: false);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(["snapshot-2"], handler.RemainingSnapshots);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotDeleteFailureStopsCleanup_ReturnsFailed()
    {
        // Arrange
        _stopOnDeleteFailure = true;
        var handler = new CleanupHandler { Refuse = request => IsDeleteOf(request, "snapshot-1") ? HttpStatusCode.InternalServerError : null };
        var job = CreateSnapshotJob(handler, throwExceptions: false);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(3, handler.RemainingSnapshots.Count);
    }

    [Theory]
    [InlineData(3)]
    // More than ten snapshots are deleted with one request, which Elasticsearch refuses as a whole.
    [InlineData(12)]
    public async Task RunAsync_WhenOneSnapshotIsAlreadyDeleted_DeletesTheOthersAndReturnsSuccess(int snapshotCount)
    {
        // Arrange
        var handler = new CleanupHandler { SnapshotCount = snapshotCount, MissingSnapshot = "snapshot-2" };
        var job = CreateSnapshotJob(handler, throwExceptions: false);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Empty(handler.RemainingSnapshots);
        Assert.Equal(0, _deleteFailures);
    }

    [Theory]
    [InlineData(0, 2020)]
    [InlineData(3, 2100)]
    public async Task RunAsync_WhenNoSnapshotIsExpired_ReturnsSuccess(int snapshotCount, int endYear)
    {
        // Arrange. Guard, passes without the change.
        var handler = new CleanupHandler { SnapshotCount = snapshotCount, SnapshotEndYear = endYear };
        var job = CreateSnapshotJob(handler, throwExceptions: false);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(0, handler.DeleteCount);
    }

    private static bool IsListingOf(HttpRequestMessage request, string repository)
    {
        return request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath.StartsWith($"/_snapshot/{repository}/", StringComparison.Ordinal);
    }

    private static bool IsDeleteOf(HttpRequestMessage request, string snapshot)
    {
        return request.Method == HttpMethod.Delete && request.RequestUri!.AbsolutePath.EndsWith($"/{snapshot}", StringComparison.Ordinal);
    }

    private static void AssertFailed(JobResult result)
    {
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    private static Task ShutDownDuringRequestAsync(CancellationTokenSource shutdown, CancellationToken requestCancellationToken)
    {
        shutdown.Cancel();
        return Task.Delay(Timeout.Infinite, requestCancellationToken);
    }

    private IJob CreateJob(bool cleanupSnapshots, HttpMessageHandler handler, bool throwExceptions, ILockProvider? lockProvider = null)
    {
        if (cleanupSnapshots)
            return CreateSnapshotJob(handler, throwExceptions);

        return new RecordingCleanupIndexesJob(CreateClient(handler, throwExceptions), lockProvider ?? new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log), this);
    }

    private CleanupSnapshotJob CreateSnapshotJob(HttpMessageHandler handler, bool throwExceptions, params string[] repositories)
    {
        var job = new RecordingCleanupSnapshotJob(CreateClient(handler, throwExceptions), this);
        foreach (string repository in repositories)
            job.AddRepository(repository, TimeSpan.FromDays(3));

        return job;
    }

    private static ElasticsearchClient CreateClient(HttpMessageHandler handler, bool throwExceptions)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler));
        return new ElasticsearchClient(settings.ThrowExceptions(throwExceptions));
    }

    private sealed class RecordingCleanupIndexesJob(ElasticsearchClient client, ILockProvider lockProvider, CleanupJobTests test)
        : CleanupIndexesJob(client, lockProvider, TimeProvider.System, test.Log)
    {
        public override Task<bool> OnIndexDeleteFailure(string indexName, TimeSpan duration, DeleteIndexResponse? response, Exception? ex)
        {
            test._deleteFailures++;
            return base.OnIndexDeleteFailure(indexName, duration, response, ex);
        }

        public override Task OnCompleted(IReadOnlyCollection<string> deletedIndexes, TimeSpan duration)
        {
            test._completed = true;
            return base.OnCompleted(deletedIndexes, duration);
        }
    }

    private sealed class RecordingCleanupSnapshotJob(ElasticsearchClient client, CleanupJobTests test) : CleanupSnapshotJob(client, test.Log)
    {
        public override async Task<bool> OnSnapshotDeleteFailure(string snapshotName, TimeSpan duration, DeleteSnapshotResponse? response, Exception? ex)
        {
            test._deleteFailures++;
            return await base.OnSnapshotDeleteFailure(snapshotName, duration, response, ex) && !test._stopOnDeleteFailure;
        }

        public override Task OnCompleted()
        {
            test._completed = true;
            return base.OnCompleted();
        }
    }

    /// <summary>A lock that another instance holds until the host shuts down, which ends the wait for it.</summary>
    private sealed class LockHeldUntilShutdown(CancellationTokenSource shutdown) : ILockProvider
    {
        public Task<ILock?> TryAcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default)
        {
            shutdown.Cancel();
            return Task.FromResult<ILock?>(null);
        }

        public Task<ILock> AcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> IsLockedAsync(string resource) => Task.FromResult(true);
        public Task ReleaseAsync(string resource, string lockId) => Task.CompletedTask;
        public Task ReleaseAsync(string resource) => Task.CompletedTask;
        public Task RenewAsync(string resource, string lockId, TimeSpan? timeUntilExpires = null) => Task.CompletedTask;
    }

    /// <summary>
    /// Lists three expired indexes, and the same expired snapshots and a current one in every repository. Like
    /// Elasticsearch, it deletes no snapshot of a request if one of them is missing.
    /// </summary>
    private sealed class CleanupHandler : HttpMessageHandler
    {
        private const string Indexes = """{"logstash-2020.01.01":{"aliases":{}},"logstash-2020.01.02":{"aliases":{}},"logstash-2020.01.03":{"aliases":{}}}""";
        private HashSet<string>? _remainingSnapshots;

        public int DeleteCount { get; private set; }
        public Func<CancellationToken, Task>? OnDelete { get; init; }
        public Func<CancellationToken, Task>? OnList { get; init; }

        /// <summary>The status of a request that Elasticsearch refuses, or null for a request that it answers.</summary>
        public Func<HttpRequestMessage, HttpStatusCode?> Refuse { get; init; } = _ => null;

        public int SnapshotCount { get; init; } = 3;
        public int SnapshotEndYear { get; init; } = 2020;

        /// <summary>A snapshot that is listed but no longer exists.</summary>
        public string? MissingSnapshot { get; init; }

        public HashSet<string> RemainingSnapshots => _remainingSnapshots ??= SnapshotNames.Where(s => !String.Equals(s, MissingSnapshot)).ToHashSet();

        private IEnumerable<string> SnapshotNames => Enumerable.Range(1, SnapshotCount).Select(i => $"snapshot-{i}");

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            bool isDelete = request.Method == HttpMethod.Delete;
            if (isDelete)
                DeleteCount++;

            var onRequest = isDelete ? OnDelete : OnList;
            if (onRequest is not null)
                await onRequest(cancellationToken);

            bool isSnapshotRequest = request.RequestUri!.AbsolutePath.StartsWith("/_snapshot", StringComparison.Ordinal);
            var statusCode = Refuse(request) ?? HttpStatusCode.OK;
            string content = Indexes;
            if (statusCode is HttpStatusCode.OK && isSnapshotRequest && isDelete)
            {
                string[] names = Uri.UnescapeDataString(request.RequestUri.Segments[^1]).Split(',');
                if (names.All(RemainingSnapshots.Contains))
                    RemainingSnapshots.ExceptWith(names);
                else
                    statusCode = HttpStatusCode.NotFound;
            }
            else if (isSnapshotRequest)
            {
                var snapshots = SnapshotNames.Select(s => ToJson(s, SnapshotEndYear)).Append(ToJson("snapshot-current", 2100));
                content = $$"""{"snapshots":[{{String.Join(',', snapshots)}}],"total":{{SnapshotCount + 1}},"remaining":0}""";
            }

            // Without the error in the body the client takes a 404 for an answer.
            if (statusCode is not HttpStatusCode.OK)
                content = $$"""{"error":{"type":"exception","reason":"refused"},"status":{{(int)statusCode}}}""";

            var response = new HttpResponseMessage(statusCode)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }

        private static string ToJson(string snapshot, int endYear)
        {
            return $$"""{"snapshot":"{{snapshot}}","uuid":"{{snapshot}}","state":"SUCCESS","end_time":"{{endYear}}-01-01T00:00:00.000Z"}""";
        }
    }
}
