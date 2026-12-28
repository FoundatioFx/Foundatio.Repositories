using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Resilience;
using Foundatio.Xunit;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class SnapshotJobTests : TestWithLoggingBase
{
    public SnapshotJobTests(ITestOutputHelper output) : base(output)
    {
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotSucceeds_ReturnsSuccess()
    {
        // Arrange. Guard, passes without the change.
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS", "SUCCESS"));

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
    }

    [Theory]
    [InlineData("FAILED")]
    [InlineData("PARTIAL")]
    // An aborted snapshot is in progress until it is gone.
    [InlineData("MISSING")]
    public async Task RunAsync_WhenSnapshotEndsWithoutSuccess_ReturnsFailed(string state)
    {
        // Arrange
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS", state));

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotDoesNotEndInTime_ReturnsFailed()
    {
        // Arrange
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS"));

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    [Fact]
    public async Task RunAsync_WhenLockIsUnavailable_ReturnsCancelledWithoutCreatingSnapshot()
    {
        // Arrange
        var handler = new SnapshotHandler("SUCCESS");
        var job = CreateJob(handler, new UnavailableLockProvider());

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.False(result.IsSuccess);
        Assert.False(handler.SnapshotCreated);
    }

    [Fact]
    public async Task RunAsync_WhenOneStateRequestFailsWithThrowingClient_KeepsWaiting()
    {
        // Arrange
        var handler = new SnapshotHandler("IN_PROGRESS", "IN_PROGRESS", "SUCCESS")
        {
            OnStateRequest = (requestNumber, _) => requestNumber is 2 ? throw new HttpRequestException("Connection refused") : Task.CompletedTask
        };
        var job = CreateJob(handler, throwExceptions: true);

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
    }

    [Fact]
    public async Task RunAsync_WhenShutdownInterruptsTheWait_ReturnsCancelled()
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new SnapshotHandler("IN_PROGRESS")
        {
            OnStateRequest = async (_, requestCancellationToken) =>
            {
                shutdown.Cancel();
                await Task.Delay(Timeout.Infinite, requestCancellationToken);
            }
        };
        var job = CreateJob(handler);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenShutdownInterruptsRepositoryCheckOrCreate_ReturnsCancelled(bool duringCreate, bool throwExceptions)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new SnapshotHandler("SUCCESS")
        {
            OnRequest = async (request, requestCancellationToken) =>
            {
                if (duringCreate != (request.Method == HttpMethod.Put))
                    return;

                shutdown.Cancel();
                await Task.Delay(Timeout.Infinite, requestCancellationToken);
            }
        };
        var job = CreateJob(handler, throwExceptions: throwExceptions);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(duringCreate ? 2 : 1, handler.RequestCount);
    }

    private SnapshotJob CreateJob(HttpMessageHandler handler, ILockProvider? lockProvider = null, bool throwExceptions = false)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler));
        lockProvider ??= new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
        var policyProvider = new ResiliencePolicyProvider().WithPolicy<SnapshotJob>(new ResiliencePolicy { MaxAttempts = 1 });
        return new SnapshotJob(new ElasticsearchClient(settings.ThrowExceptions(throwExceptions)), lockProvider, new SkippingTimeProvider(), policyProvider, Log);
    }

    /// <summary>
    /// A clock on which every delay moves the time forward by its length. The delay itself ends at once, or after
    /// <paramref name="realDelay"/> when a real server needs time between two requests.
    /// </summary>
    internal sealed class SkippingTimeProvider(TimeSpan realDelay = default) : TimeProvider
    {
        private long _utcTicks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (dueTime <= TimeSpan.Zero)
                return base.CreateTimer(callback, state, dueTime, period);

            Interlocked.Add(ref _utcTicks, dueTime.Ticks);
            return base.CreateTimer(callback, state, realDelay, period);
        }
    }

    /// <summary>A lock that another instance holds.</summary>
    private sealed class UnavailableLockProvider : ILockProvider
    {
        public Task<ILock> AcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<ILock?> TryAcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => Task.FromResult<ILock?>(null);
        public Task<bool> IsLockedAsync(string resource) => Task.FromResult(true);
        public Task ReleaseAsync(string resource, string lockId) => Task.CompletedTask;
        public Task ReleaseAsync(string resource) => Task.CompletedTask;
        public Task RenewAsync(string resource, string lockId, TimeSpan? timeUntilExpires = null) => Task.CompletedTask;
    }

    /// <summary>
    /// Has the repository, accepts the snapshot and reports the given states one after another, then keeps reporting
    /// the last one.
    /// </summary>
    private sealed class SnapshotHandler(params string[] states) : HttpMessageHandler
    {
        private int _stateRequests;

        public bool SnapshotCreated { get; private set; }
        public int RequestCount { get; private set; }

        /// <summary>Called before a request is answered.</summary>
        public Func<HttpRequestMessage, CancellationToken, Task>? OnRequest { get; init; }

        /// <summary>Called with the number of the state request, starting at 1, before it is answered.</summary>
        public Func<int, CancellationToken, Task>? OnStateRequest { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            RequestCount++;
            if (OnRequest is not null)
                await OnRequest(request, cancellationToken);

            string path = request.RequestUri!.AbsolutePath;
            string content = """{"accepted":true}""";
            var statusCode = HttpStatusCode.OK;
            if (request.Method == HttpMethod.Put)
            {
                SnapshotCreated = true;
            }
            else if (path is "/_snapshot/data")
            {
                content = """{"data":{"type":"fs","settings":{"location":"data"}}}""";
            }
            else
            {
                int requestNumber = ++_stateRequests;
                if (OnStateRequest is not null)
                    await OnStateRequest(requestNumber, cancellationToken);

                string state = states[Math.Min(requestNumber, states.Length) - 1];

                // The status API has no partial state: it reports a partial snapshot as a success.
                if (state is "PARTIAL" && path.EndsWith("/_status", StringComparison.Ordinal))
                    state = "SUCCESS";

                if (state is "MISSING")
                {
                    statusCode = HttpStatusCode.NotFound;
                    content = """{"error":{"type":"snapshot_missing_exception","reason":"snapshot is missing"},"status":404}""";
                }
                else
                {
                    content = $$"""{"snapshots":[{"snapshot":"snapshot","uuid":"1","state":"{{state}}"}],"total":1,"remaining":0}""";
                }
            }

            var response = new HttpResponseMessage(statusCode)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }
    }
}
