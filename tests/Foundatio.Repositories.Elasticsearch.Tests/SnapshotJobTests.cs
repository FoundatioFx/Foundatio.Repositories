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
using Microsoft.Extensions.Time.Testing;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class SnapshotJobTests : TestWithLoggingBase
{
    private readonly FakeTimeProvider _timeProvider = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly ILockProvider _lockProvider;

    public SnapshotJobTests(ITestOutputHelper output) : base(output)
    {
        _lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotCompletes_ReturnsSuccess()
    {
        // Arrange
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS", "SUCCESS"));

        // Act
        var result = await RunAsync(job, TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Contains(Log.LogEntries, e => e.Message.StartsWith("Completed snapshot", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("FAILED")]
    [InlineData("PARTIAL")]
    [InlineData("MISSING")]
    public async Task RunAsync_WhenSnapshotEndsWithoutSuccess_ReturnsFailed(string state)
    {
        // Arrange
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS", state));

        // Act
        var result = await RunAsync(job, TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
        Assert.Contains(state, result.Message);
        Assert.Contains(Log.LogEntries, IsFailure);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotNeverCompletes_ReturnsFailed()
    {
        // Arrange
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS"));

        // Act
        var result = await RunAsync(job, TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
        Assert.Contains("IN_PROGRESS", result.Message);
        Assert.Contains(Log.LogEntries, IsFailure);
    }

    [Theory]
    [InlineData("GET", "/_snapshot/data")]
    [InlineData("PUT", "/_snapshot/data/data-2026-01-01-00-00")]
    [InlineData("GET", "/_snapshot/data/data-2026-01-01-00-00")]
    public async Task RunAsync_WhenShutdownCancelsRequest_ReturnsCancelledWithoutLoggingFailure(string method, string path)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS")
        {
            OnRequest = async (request, token) =>
            {
                if (request.Method.Method != method || request.RequestUri!.AbsolutePath.Replace("/_status", String.Empty) != path)
                    return;

                shutdown.Cancel();
                await Task.Delay(Timeout.Infinite, token);
            }
        });

        // Act
        var result = await RunAsync(job, shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.DoesNotContain(Log.LogEntries, IsFailure);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenOneRequestFailsWhileWaiting_KeepsWaiting(bool throwExceptions)
    {
        // Arrange
        int statusRequests = 0;
        var job = CreateJob(new SnapshotHandler("IN_PROGRESS", "SUCCESS")
        {
            OnRequest = (request, _) =>
            {
                if (request.RequestUri!.AbsolutePath.StartsWith("/_snapshot/data/", StringComparison.Ordinal) && request.Method == HttpMethod.Get && ++statusRequests is 2)
                    throw new HttpRequestException("Connection refused");

                return Task.CompletedTask;
            }
        }, throwExceptions);

        // Act
        var result = await RunAsync(job, TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(3, statusRequests);
    }

    [Fact]
    public async Task RunAsync_WhenShutdownCancelsWaitingForLock_ReturnsCancelled()
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        await using var otherProcess = await _lockProvider.AcquireAsync("es-snapshot", cancellationToken: TestCancellationToken);
        var job = CreateJob(new SnapshotHandler("SUCCESS"));
        shutdown.CancelAfter(TimeSpan.FromMilliseconds(250));

        // Act
        var result = await RunAsync(job, shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
    }

    private SnapshotJob CreateJob(HttpMessageHandler handler, bool throwExceptions = false)
    {
        var invoker = new HttpRequestInvoker((_, _) => handler);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), invoker).ThrowExceptions(throwExceptions));
        var policyProvider = new ResiliencePolicyProvider().WithPolicy<SnapshotJob>(new ResiliencePolicy { MaxAttempts = 1 });
        return new SnapshotJob(client, _lockProvider, _timeProvider, policyProvider, Log);
    }

    private async Task<JobResult> RunAsync(IJob job, CancellationToken cancellationToken)
    {
        var run = job.TryRunAsync(cancellationToken);
        using var testTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (!run.IsCompleted)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(5), testTimeout.Token);
            _timeProvider.Advance(TimeSpan.FromMinutes(1));
        }

        return await run;
    }

    private static bool IsFailure(LogEntry entry) => entry.Message.StartsWith("Failed snapshot", StringComparison.Ordinal);

    /// <summary>Accepts the snapshot and reports the given states one after another, then keeps reporting the last one.</summary>
    private sealed class SnapshotHandler(params string[] states) : HttpMessageHandler
    {
        private int _index;

        public Func<HttpRequestMessage, CancellationToken, Task>? OnRequest { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (OnRequest is not null)
                await OnRequest(request, cancellationToken);

            string path = request.RequestUri!.AbsolutePath;
            string content = """{"accepted":true}""";
            var statusCode = HttpStatusCode.OK;
            if (path is "/_snapshot/data")
            {
                content = """{"data":{"type":"fs","settings":{"location":"data"}}}""";
            }
            else if (request.Method == HttpMethod.Get)
            {
                string state = states[Math.Min(_index++, states.Length - 1)];
                if (state is "MISSING")
                {
                    statusCode = HttpStatusCode.NotFound;
                    content = """{"error":{"type":"snapshot_missing_exception","reason":"[data:data-2026-01-01-00-00] is missing"},"status":404}""";
                }
                else if (path.EndsWith("/_status", StringComparison.Ordinal))
                {
                    // The status API has no partial state, it reports a partial snapshot as a success.
                    content = $$"""{"snapshots":[{"snapshot":"data-2026-01-01-00-00","repository":"data","uuid":"1","state":"{{(state is "PARTIAL" ? "SUCCESS" : state)}}","indices":{ } } ]}""";
                }
                else
                {
                    content = $$"""{"snapshots":[{"snapshot":"data-2026-01-01-00-00","uuid":"1","state":"{{state}}","indices":[],"data_streams":[]}],"total":1,"remaining":0}""";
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
