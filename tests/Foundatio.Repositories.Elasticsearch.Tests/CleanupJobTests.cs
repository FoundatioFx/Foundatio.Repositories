using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Snapshot;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Resilience;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class CleanupJobTests : TestWithLoggingBase
{
    private const string Indexes = """{"logstash-2020.01.01":{"aliases":{}},"logstash-2020.01.02":{"aliases":{}},"logstash-2020.01.03":{"aliases":{}}}""";
    private const string Snapshots = """
        {"snapshots":[
            {"snapshot":"snapshot-1","uuid":"1","state":"SUCCESS","indices":[],"data_streams":[],"end_time":"2020-01-01T00:00:00.000Z"},
            {"snapshot":"snapshot-2","uuid":"2","state":"SUCCESS","indices":[],"data_streams":[],"end_time":"2020-01-02T00:00:00.000Z"},
            {"snapshot":"snapshot-3","uuid":"3","state":"SUCCESS","indices":[],"data_streams":[],"end_time":"2020-01-03T00:00:00.000Z"},
            {"snapshot":"recent","uuid":"4","state":"SUCCESS","indices":[],"data_streams":[],"end_time":"2100-01-01T00:00:00.000Z"}
        ],"total":4,"remaining":0}
        """;

    public CleanupJobTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenShutdownCancelsDelete_StopsWithoutLoggingFailure(bool cleanupSnapshots, bool throwExceptions)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new CleanupHandler(async token =>
        {
            shutdown.Cancel();
            await Task.Delay(Timeout.Infinite, token);
        });
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.DoesNotContain(Log.LogEntries, IsDeleteFailure);
        Assert.Equal(1, handler.DeleteCount);
        Assert.True(result.IsCancelled);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenShutdownCancelsListing_ReturnsCancelledWithoutLoggingError(bool cleanupSnapshots, bool throwExceptions)
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var handler = new CleanupHandler(_ => Task.CompletedTask, async token =>
        {
            shutdown.Cancel();
            await Task.Delay(Timeout.Infinite, token);
        });
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(0, handler.DeleteCount);
        Assert.DoesNotContain(Log.LogEntries, e => e.LogLevel is LogLevel.Error);
    }

    [Fact]
    public async Task RunAsync_WhenShutdownCancelsWaitingForLock_ReturnsCancelled()
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
        await using var otherProcess = await lockProvider.AcquireAsync("es-delete-index", cancellationToken: TestCancellationToken);
        var handler = new CleanupHandler(_ => Task.CompletedTask);
        var job = new CleanupIndexesJob(CreateClient(handler, throwExceptions: false), lockProvider, TimeProvider.System, Log);
        shutdown.CancelAfter(TimeSpan.FromMilliseconds(250));

        // Act
        var result = await job.TryRunAsync(shutdown.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(0, handler.DeleteCount);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RunAsync_WhenDeleteTimesOut_LogsFailureAndContinues(bool cleanupSnapshots, bool throwExceptions)
    {
        // Arrange
        var handler = new CleanupHandler(_ => throw new TaskCanceledException("The request timed out."));
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        AssertEveryDeleteFailureLogged(cleanupSnapshots ? "snapshot-" : "logstash-2020.01.0");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenResiliencePolicyTimesOut_LogsFailureAndContinues(bool throwExceptions)
    {
        // Arrange
        var handler = new CleanupHandler(token => Task.Delay(Timeout.Infinite, token));
        var policyProvider = new ResiliencePolicyProvider().WithPolicy<CleanupSnapshotJob>(new ResiliencePolicy { MaxAttempts = 1, Timeout = TimeSpan.FromMilliseconds(50) });
        var job = new CleanupSnapshotJob(CreateClient(handler, throwExceptions), TimeProvider.System, policyProvider, Log);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        AssertEveryDeleteFailureLogged("snapshot-");
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 2)]
    public async Task RunAsync_WhenListingFails_ReturnsFailed(bool cleanupSnapshots, int expectedListCount)
    {
        // Arrange
        int listCount = 0;
        var handler = new CleanupHandler(_ => Task.CompletedTask, _ =>
        {
            listCount++;
            throw new HttpRequestException("Connection refused");
        });
        var job = CreateJob(cleanupSnapshots, handler, throwExceptions: false, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(expectedListCount, listCount);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotListingThrows_TriesTheOtherRepositories()
    {
        // Arrange
        int listCount = 0;
        var handler = new CleanupHandler(_ => Task.CompletedTask, _ => ++listCount is 1 ? throw new HttpRequestException("Connection refused") : Task.CompletedTask);
        var job = CreateJob(cleanupSnapshots: true, handler, throwExceptions: true, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Contains("first", result.Message);
        Assert.DoesNotContain("second", result.Message);
        Assert.Equal(3, handler.DeleteCount);
    }

    [Fact]
    public async Task RunAsync_WhenOneIndexDeleteFails_CompletesWithTheDeletedIndexes()
    {
        // Arrange
        int deleteCount = 0;
        var handler = new CleanupHandler(_ => ++deleteCount is 2 ? throw new HttpRequestException("Connection refused") : Task.CompletedTask);
        var job = new RecordingCleanupIndexesJob(CreateClient(handler, throwExceptions: false), Log);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Contains("logstash-2020.01.02", result.Message);
        Assert.Equal(["logstash-2020.01.01", "logstash-2020.01.03"], job.DeletedIndexes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenIndexesAreAlreadyDeleted_ReturnsSuccessWithoutLoggingFailure(bool throwExceptions)
    {
        // Arrange
        var handler = new CleanupHandler(_ => Task.CompletedTask) { IndexesAreMissing = true };
        var job = new RecordingCleanupIndexesJob(CreateClient(handler, throwExceptions), Log);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(3, handler.DeleteCount);
        Assert.Empty(job.DeletedIndexes!);
        Assert.DoesNotContain(Log.LogEntries, IsDeleteFailure);
    }

    [Theory]
    [InlineData(3, false)]
    [InlineData(3, true)]
    [InlineData(12, false)]
    [InlineData(12, true)]
    public async Task RunAsync_WhenOneSnapshotIsAlreadyDeleted_DeletesTheOthers(int snapshotCount, bool throwExceptions)
    {
        // Arrange
        var handler = new SnapshotRepositoryHandler(snapshotCount, missingSnapshot: "snapshot-2");
        var job = CreateJob(cleanupSnapshots: true, handler, throwExceptions, "data");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Empty(handler.RemainingSnapshots);
        Assert.DoesNotContain(Log.LogEntries, IsDeleteFailure);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotDeleteFailureStopsCleanup_ReturnsFailed()
    {
        // Arrange
        var handler = new CleanupHandler(_ => throw new HttpRequestException("Connection refused"));
        var job = new StoppingCleanupSnapshotJob(CreateClient(handler, throwExceptions: false), Log);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(1, handler.DeleteCount);
    }

    [Theory]
    [InlineData("01:SUCCESS 02:SUCCESS 03:PARTIAL 04:FAILED 05:IN_PROGRESS", "01 03 04", "02")]
    [InlineData("01:SUCCESS 30:FAILED 31:PARTIAL", "", "01")]
    [InlineData("01:SUCCESS 02:FAILED 30:SUCCESS", "01 02", null)]
    [InlineData("01:PARTIAL 02:FAILED", "01 02", null)]
    public async Task RunAsync_WithOldSnapshots_KeepsNewestSuccessfulSnapshot(string snapshots, string expectedDeleted, string? expectedKept)
    {
        // Arrange
        var handler = new CleanupHandler(_ => Task.CompletedTask) { SnapshotsByRepository = { ["data"] = snapshots } };
        var job = CreateSnapshotJob(handler, "data");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(expectedDeleted.Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(day => $"/_snapshot/data/{day}"), handler.DeletedPaths);
        Assert.Equal(expectedKept is not null, Log.LogEntries.Any(e => e.LogLevel is LogLevel.Warning && e.Message.StartsWith($"Keeping snapshot {expectedKept} ", StringComparison.Ordinal)));
        Assert.DoesNotContain(Log.LogEntries, e => e.LogLevel is LogLevel.Error && expectedKept is not null && e.Message.Contains(expectedKept, StringComparison.Ordinal));
    }

    [Fact]
    public async Task RunAsync_WithTwoRepositories_KeepsNewestSuccessfulSnapshotInEach()
    {
        // Arrange
        var handler = new CleanupHandler(_ => Task.CompletedTask)
        {
            SnapshotsByRepository = { ["first"] = "01:SUCCESS 02:FAILED", ["second"] = "03:SUCCESS 04:SUCCESS" }
        };
        var job = CreateSnapshotJob(handler, "first", "second");

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(["/_snapshot/first/02", "/_snapshot/second/03"], handler.DeletedPaths);
    }

    private CleanupSnapshotJob CreateSnapshotJob(HttpMessageHandler handler, params string[] repositories)
    {
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2026, 1, 31, 12, 0, 0, TimeSpan.Zero));
        var job = new CleanupSnapshotJob(CreateClient(handler, throwExceptions: false), timeProvider, Log);
        foreach (string repository in repositories)
            job.AddRepository(repository, TimeSpan.FromDays(3));

        return job;
    }

    private IJob CreateJob(bool cleanupSnapshots, HttpMessageHandler handler, bool throwExceptions, params string[] repositories)
    {
        var client = CreateClient(handler, throwExceptions);
        if (cleanupSnapshots)
        {
            var job = new CleanupSnapshotJob(client, Log);
            foreach (string repository in repositories)
                job.AddRepository(repository, TimeSpan.FromDays(1));

            return job;
        }

        var lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
        return new CleanupIndexesJob(client, lockProvider, TimeProvider.System, Log);
    }

    private static ElasticsearchClient CreateClient(HttpMessageHandler handler, bool throwExceptions)
    {
        var invoker = new HttpRequestInvoker((_, _) => handler);
        return new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), invoker).ThrowExceptions(throwExceptions));
    }

    private static void AssertFailed(JobResult result)
    {
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
        Assert.NotEmpty(result.Message);
    }

    private void AssertEveryDeleteFailureLogged(string namePrefix)
    {
        for (int i = 1; i <= 3; i++)
            Assert.Contains(Log.LogEntries, e => IsDeleteFailure(e) && e.LogLevel is LogLevel.Error && e.Message.Contains($"{namePrefix}{i} after", StringComparison.Ordinal));
    }

    private static bool IsDeleteFailure(LogEntry entry) => entry.Message.StartsWith("Failed to delete", StringComparison.Ordinal);

    private sealed class RecordingCleanupIndexesJob(ElasticsearchClient client, ILoggerFactory loggerFactory)
        : CleanupIndexesJob(client, new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), loggerFactory), TimeProvider.System, loggerFactory)
    {
        public IReadOnlyCollection<string>? DeletedIndexes { get; private set; }

        public override Task OnCompleted(IReadOnlyCollection<string> deletedIndexes, TimeSpan duration)
        {
            DeletedIndexes = deletedIndexes;
            return base.OnCompleted(deletedIndexes, duration);
        }
    }

    private sealed class StoppingCleanupSnapshotJob(ElasticsearchClient client, ILoggerFactory loggerFactory) : CleanupSnapshotJob(client, loggerFactory)
    {
        public override async Task<bool> OnSnapshotDeleteFailure(string snapshotName, TimeSpan duration, DeleteSnapshotResponse? response, Exception? ex)
        {
            await base.OnSnapshotDeleteFailure(snapshotName, duration, response, ex);
            return false;
        }
    }

    /// <summary>Lists one snapshot that no longer exists. Like Elasticsearch, it deletes nothing if any name in a request is missing.</summary>
    private sealed class SnapshotRepositoryHandler(int snapshotCount, string missingSnapshot) : HttpMessageHandler
    {
        private readonly string[] _snapshots = Enumerable.Range(1, snapshotCount).Select(i => $"snapshot-{i}").ToArray();
        private HashSet<string>? _remainingSnapshots;

        public HashSet<string> RemainingSnapshots => _remainingSnapshots ??= _snapshots.Where(s => s != missingSnapshot).ToHashSet();

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var statusCode = HttpStatusCode.OK;
            string content = """{"acknowledged":true}""";
            if (request.Method == HttpMethod.Delete)
            {
                string[] names = Uri.UnescapeDataString(request.RequestUri!.Segments[^1]).Split(',');
                if (names.All(RemainingSnapshots.Contains))
                {
                    RemainingSnapshots.ExceptWith(names);
                }
                else
                {
                    statusCode = HttpStatusCode.NotFound;
                    content = """{"error":{"type":"snapshot_missing_exception","reason":"[data:snapshot-2] is missing"},"status":404}""";
                }
            }
            else
            {
                var snapshots = _snapshots.Select(s => $$"""{"snapshot":"{{s}}","uuid":"{{s}}","state":"PARTIAL","indices":[],"data_streams":[],"end_time":"2020-01-01T00:00:00.000Z"}""");
                content = $$"""{"snapshots":[{{String.Join(',', snapshots)}}],"total":{{snapshotCount}},"remaining":0}""";
            }

            var response = new HttpResponseMessage(statusCode)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }

    private sealed class CleanupHandler(Func<CancellationToken, Task> onDelete, Func<CancellationToken, Task>? onList = null) : HttpMessageHandler
    {
        public int DeleteCount { get; private set; }
        public List<string> DeletedPaths { get; } = [];

        /// <summary>The snapshots of a repository in January 2026, as a list of day:state. The day is also the name.</summary>
        public Dictionary<string, string> SnapshotsByRepository { get; } = [];

        public bool IndexesAreMissing { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Delete)
            {
                DeleteCount++;
                DeletedPaths.Add(request.RequestUri!.AbsolutePath);
                await onDelete(cancellationToken);
            }
            else if (onList is not null)
            {
                await onList(cancellationToken);
            }

            string content = request.RequestUri!.AbsolutePath.StartsWith("/_snapshot", StringComparison.Ordinal) ? Snapshots : Indexes;
            if (SnapshotsByRepository.TryGetValue(request.RequestUri.Segments[^2].Trim('/'), out string? snapshots))
                content = CreateSnapshots(snapshots);

            bool isMissing = request.Method == HttpMethod.Delete && IndexesAreMissing;
            if (isMissing)
                content = """{"error":{"type":"index_not_found_exception","reason":"no such index"},"status":404}""";

            var response = new HttpResponseMessage(isMissing ? HttpStatusCode.NotFound : HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }

        private static string CreateSnapshots(string snapshots)
        {
            var items = snapshots.Split(' ').Select(s => s.Split(':')).Select(s => $$"""{"snapshot":"{{s[0]}}","uuid":"{{s[0]}}","state":"{{s[1]}}","indices":[],"data_streams":[],"end_time":"2026-01-{{s[0]}}T00:00:00.000Z"}""").ToList();
            return $$"""{"snapshots":[{{String.Join(',', items)}}],"total":{{items.Count}},"remaining":0}""";
        }
    }
}
