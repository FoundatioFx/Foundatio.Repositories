using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Options;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public class DailyIndexMappingTests(ITestOutputHelper output) : TestWithLoggingBase(output)
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task GetMappingAsync_WithTimeSeriesIndex_UsesAsyncMetadataRequests(bool monthly, bool typed)
    {
        // Arrange
        string latest = monthly ? "events-v1-2026.09" : "events-v1-2026.09.07";
        string previous = monthly ? "events-v1-2026.08" : "events-v1-2026.09.06";
        using var invoker = new MappingRequestInvoker(previous, latest);
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = CreateIndex(configuration, monthly, typed);

        // Act
        var mapping = await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);

        // Assert
        Assert.IsType<KeywordProperty>(mapping?.Property);
        Assert.Equal(0, invoker.SyncRequests);
        Assert.Equal(2, invoker.Requests.Count);
        Assert.Contains("features=aliases", invoker.Requests[0].Query);
        Assert.Equal($"/{latest}/_mapping", invoker.Requests[1].AbsolutePath);
    }

    [Theory]
    [InlineData("sort")]
    [InlineData("condition")]
    [InlineData("includes")]
    [InlineData("date-range")]
    [InlineData("default-sort")]
    [InlineData("search-after")]
    [InlineData("filter-expression")]
    public async Task BuildAsync_WithColdMapping_ReturnsWithoutBlockingCaller(string operation)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        var query = new RepositoryQuery<MappingDocument>();
        var options = new CommandOptions<MappingDocument>().ElasticIndex(index);
        IElasticQueryBuilder builder;
        switch (operation)
        {
            case "sort":
                query.Sort("dynamic");
                builder = new SortQueryBuilder();
                break;
            case "condition":
                query.FieldEquals("dynamic", "value");
                builder = new FieldConditionsQueryBuilder();
                break;
            case "includes":
                query.Include("dynamic");
                builder = new FieldIncludesQueryBuilder();
                break;
            case "date-range":
                query.DateRange(DateTime.UtcNow.AddDays(-1), DateTime.UtcNow, "dynamic");
                builder = new DateRangeQueryBuilder();
                break;
            case "default-sort":
                builder = new DefaultSortQueryBuilder();
                break;
            case "search-after":
                options.SearchAfterPaging();
                builder = new SearchAfterQueryBuilder();
                break;
            default:
                query.FilterExpression("dynamic:value");
                builder = index.QueryBuilder;
                break;
        }

        var context = new QueryBuilderContext<MappingDocument>(query, options);
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Act
        var invocation = Task.Run(async () =>
        {
            var build = builder.BuildAsync(context);
            returned.TrySetResult();
            await build;
        }, TestCancellationToken);

        // Assert
        try
        {
            await returned.Task.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
            await invoker.BlockedRequestStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
            Assert.False(invocation.IsCompleted);
        }
        finally
        {
            invoker.ReleaseBlockedRequest.TrySetResult();
            await invocation.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        }

        Assert.Equal(0, invoker.SyncRequests);
        Assert.Equal(2, invoker.Requests.Count);
    }

    [Fact]
    public async Task GetMappingAsync_WhenOneCallerCancels_OtherCallersShareTheLoad()
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var callerCancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);

        // Act: the cancelled caller is the one that started the load.
        var cancelled = index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: callerCancellation.Token).AsTask();
        var waiting = index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken).AsTask();
        await callerCancellation.CancelAsync();

        // Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        invoker.ReleaseBlockedRequest.TrySetResult();
        Assert.True((await waiting)?.Found);
        Assert.Equal(2, invoker.Requests.Count);
    }

    [Theory]
    [InlineData(404, 200, 1)]
    [InlineData(503, 200, 1)]
    [InlineData(200, 404, 2)]
    [InlineData(200, 503, 2)]
    public async Task GetMappingAsync_AfterFailedLoad_LoadsAgain(int discoveryStatusCode, int mappingStatusCode, int expectedRequests)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07")
        {
            DiscoveryStatusCode = discoveryStatusCode,
            MappingStatusCode = mappingStatusCode
        };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        index.MappingResolver.UnmappedFieldRefreshInterval = TimeSpan.FromTicks(1);

        // Act
        var failed = await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        int failedRequests = invoker.Requests.Count;
        invoker.DiscoveryStatusCode = 200;
        invoker.MappingStatusCode = 200;
        var recovered = await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);

        // Assert
        Assert.False(failed?.Found);
        Assert.Equal(expectedRequests, failedRequests);
        Assert.True(recovered?.Found);
    }

    [Fact]
    public void GetMapping_WithSynchronousCaller_StillResolvesMapping()
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");

        // Act
        var mapping = index.MappingResolver.GetMapping("dynamic");

        // Assert
        Assert.IsType<KeywordProperty>(mapping?.Property);
        Assert.Equal(2, invoker.Requests.Count);
    }

    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    public async Task Dispose_WithMappingLoadInFlight_CancelsWithoutLoggingFailure(bool blockDiscovery, int expectedRequests)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = blockDiscovery, BlockMapping = !blockDiscovery };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        var lookup = index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken).AsTask();
        await invoker.BlockedRequestStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);

        // Act
        index.Dispose();

        // Assert
        var mapping = await lookup.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        Assert.False(mapping?.Found);
        Assert.Equal(expectedRequests, invoker.Requests.Count);
        Assert.DoesNotContain(Log.LogEntries, entry => entry.LogLevel >= LogLevel.Error);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_WithResolverNotYetPublished_PreventsLaterMappingLoads(bool creationStarted)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        using var index = new BlockingMappingIndex(configuration, started, release);
        var creation = Task.CompletedTask;
        if (creationStarted)
        {
            creation = Task.Factory.StartNew(() => index.MappingResolver, TestCancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Assert.True(started.Wait(TimeSpan.FromSeconds(5), TestCancellationToken));
        }

        // Act
        index.Dispose();
        bool createdByDispose = started.IsSet && !creationStarted;
        release.Set();
        await creation.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        var mapping = await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);

        // Assert
        Assert.False(createdByDispose);
        Assert.False(mapping?.Found);
        Assert.Empty(invoker.Requests);
    }

    private static DailyIndex CreateIndex(ElasticConfiguration configuration, bool monthly, bool typed) => (monthly, typed) switch
    {
        (true, true) => new MonthlyIndex<MappingDocument>(configuration, "events"),
        (true, false) => new MonthlyIndex(configuration, "events"),
        (false, true) => new DailyIndex<MappingDocument>(configuration, "events"),
        _ => new DailyIndex(configuration, "events")
    };

    private sealed class BlockingMappingIndex(IElasticConfiguration configuration, ManualResetEventSlim started,
        ManualResetEventSlim release) : DailyIndex(configuration, "events")
    {
        protected override ElasticMappingResolver CreateMappingResolver()
        {
            started.Set();
            Assert.True(release.Wait(TimeSpan.FromSeconds(5)));
            return base.CreateMappingResolver();
        }
    }

    private sealed class MappingDocument;

    private sealed class MappingConfiguration(MappingRequestInvoker invoker, ILoggerFactory loggerFactory) : ElasticConfiguration(loggerFactory: loggerFactory)
    {
        protected override ElasticsearchClient CreateElasticClient() => new(new ElasticsearchClientSettings(
            new SingleNodePool(new Uri("http://localhost:9200")), invoker).DisablePing().MaximumRetries(0));
    }

    /// <summary>Answers names-and-aliases discovery and mapping requests in memory, recording which client path made them.</summary>
    private sealed class MappingRequestInvoker(params string[] indexNames)
        : InMemoryRequestInvoker([], 200, headers: new Dictionary<string, IEnumerable<string>> { { "x-elastic-product", ["Elasticsearch"] } }), IRequestInvoker
    {
        public int DiscoveryStatusCode { get; set; } = 200;
        public int MappingStatusCode { get; set; } = 200;
        public bool BlockDiscovery { get; init; }
        public bool BlockMapping { get; init; }
        public int SyncRequests { get; private set; }
        public List<Uri> Requests { get; } = [];
        public TaskCompletionSource BlockedRequestStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseBlockedRequest { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public new TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData)
            where TResponse : TransportResponse, new()
        {
            SyncRequests++;
            WaitForReleaseAsync(endpoint.Uri).Wait(TimeSpan.FromSeconds(10));
            var (body, statusCode) = GetResponse(endpoint.Uri);
            return BuildResponse<TResponse>(endpoint, boundConfiguration, postData, body, statusCode);
        }

        public new async Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration,
            PostData? postData, CancellationToken cancellationToken = default)
            where TResponse : TransportResponse, new()
        {
            // Like the HTTP transport, report cancellation as an invalid response instead of throwing.
            await WaitForReleaseAsync(endpoint.Uri).WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            var (body, statusCode) = cancellationToken.IsCancellationRequested ? ([], 500) : GetResponse(endpoint.Uri);
            return await BuildResponseAsync<TResponse>(endpoint, boundConfiguration, postData, CancellationToken.None, body, statusCode);
        }

        private Task WaitForReleaseAsync(Uri uri)
        {
            Requests.Add(uri);
            if (!(IsMappingRequest(uri) ? BlockMapping : BlockDiscovery))
                return Task.CompletedTask;

            BlockedRequestStarted.TrySetResult();
            return ReleaseBlockedRequest.Task;
        }

        private (byte[] Body, int StatusCode) GetResponse(Uri uri)
        {
            int statusCode = IsMappingRequest(uri) ? MappingStatusCode : DiscoveryStatusCode;
            if (statusCode is not 200)
                return (Encoding.UTF8.GetBytes($$"""{"error":{"type":"test_failure","reason":"test failure"},"status":{{statusCode}}}"""), statusCode);

            string[] names = IsMappingRequest(uri) ? [uri.AbsolutePath.Split('/')[1]] : indexNames;
            string index = IsMappingRequest(uri) ? """{"mappings":{"properties":{"id":{"type":"keyword"},"dynamic":{"type":"keyword"}}}}""" : """{"aliases":{}}""";
            return (Encoding.UTF8.GetBytes($"{{{String.Join(',', names.Select(name => $"\"{name}\":{index}"))}}}"), statusCode);
        }

        private static bool IsMappingRequest(Uri uri) => uri.AbsolutePath.EndsWith("/_mapping", StringComparison.Ordinal);
    }
}
