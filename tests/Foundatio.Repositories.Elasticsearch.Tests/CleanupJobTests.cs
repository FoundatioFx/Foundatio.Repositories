using System;
using System.Collections.Generic;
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

    private static Task ShutDownDuringRequestAsync(CancellationTokenSource shutdown, CancellationToken requestCancellationToken)
    {
        shutdown.Cancel();
        return Task.Delay(Timeout.Infinite, requestCancellationToken);
    }

    private IJob CreateJob(bool cleanupSnapshots, HttpMessageHandler handler, bool throwExceptions, ILockProvider? lockProvider = null)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler));
        var client = new ElasticsearchClient(settings.ThrowExceptions(throwExceptions));
        if (cleanupSnapshots)
            return new RecordingCleanupSnapshotJob(client, this);

        return new RecordingCleanupIndexesJob(client, lockProvider ?? new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log), this);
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
        public override Task<bool> OnSnapshotDeleteFailure(string snapshotName, TimeSpan duration, DeleteSnapshotResponse? response, Exception? ex)
        {
            test._deleteFailures++;
            return base.OnSnapshotDeleteFailure(snapshotName, duration, response, ex);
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

    private sealed class CleanupHandler : HttpMessageHandler
    {
        private const string Indexes = """{"logstash-2020.01.01":{"aliases":{}},"logstash-2020.01.02":{"aliases":{}},"logstash-2020.01.03":{"aliases":{}}}""";
        private const string Snapshots = """
            {"snapshots":[
                {"snapshot":"snapshot-1","uuid":"1","state":"SUCCESS","end_time":"2020-01-01T00:00:00.000Z"},
                {"snapshot":"snapshot-2","uuid":"2","state":"SUCCESS","end_time":"2020-01-02T00:00:00.000Z"},
                {"snapshot":"snapshot-3","uuid":"3","state":"SUCCESS","end_time":"2020-01-03T00:00:00.000Z"}
            ],"total":3,"remaining":0}
            """;

        public int DeleteCount { get; private set; }
        public Func<CancellationToken, Task>? OnDelete { get; init; }
        public Func<CancellationToken, Task>? OnList { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            bool isDelete = request.Method == HttpMethod.Delete;
            if (isDelete)
                DeleteCount++;

            var onRequest = isDelete ? OnDelete : OnList;
            if (onRequest is not null)
                await onRequest(cancellationToken);

            string content = request.RequestUri!.AbsolutePath.StartsWith("/_snapshot", StringComparison.Ordinal) ? Snapshots : Indexes;
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }
    }
}
