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
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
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
    [InlineData("include")]
    [InlineData("date-range")]
    [InlineData("default-sort")]
    [InlineData("search-after")]
    [InlineData("filter-expression")]
    [InlineData("sort-expression")]
    [InlineData("aliased-sort-expression")]
    public async Task BuildAsync_WithColdMapping_ReturnsWithoutBlockingCaller(string operation)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        var (builder, context) = CreateBuilder(index, operation, "dynamic");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => builder.BuildAsync(context));

        // Assert
        Assert.Equal(0, invoker.SyncRequests);
        Assert.Equal(2, invoker.Requests.Count);
    }

    [Theory]
    [InlineData("sort", 1)]
    [InlineData("condition", 1)]
    [InlineData("condition", 2)]
    [InlineData("contains-condition", 1)]
    [InlineData("not-contains-condition", 1)]
    [InlineData("include", 1)]
    [InlineData("exclude", 1)]
    [InlineData("required", 1)]
    [InlineData("date-range", 1)]
    [InlineData("default-sort", 1)]
    [InlineData("search-after", 1)]
    [InlineData("filter-expression", 1)]
    [InlineData("sort-expression", 1)]
    [InlineData("aliased-sort-expression", 1)]
    public async Task BuildAsync_WithUnmappedField_ReloadsMappingWithoutBlockingCaller(string operation, int blockedReload)
    {
        // Arrange: every lookup of the unmapped field reloads the mapping, and one of those reloads is held.
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true, RequestsBeforeBlocking = blockedReload * 2 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        index.MappingResolver.UnmappedFieldRefreshInterval = TimeSpan.FromTicks(1);
        await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        var (builder, context) = CreateBuilder(index, operation, "missing");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, async () =>
        {
            if (operation is "contains-condition" or "not-contains-condition")
                await Assert.ThrowsAsync<QueryValidationException>(() => builder.BuildAsync(context));
            else
                await builder.BuildAsync(context);
        });

        // Assert
        Assert.Equal(0, invoker.SyncRequests);
    }

    [Theory]
    [InlineData("default-sort", 1)]
    [InlineData("default-sort", 2)]
    [InlineData("default-sort", 3)]
    [InlineData("search-after", 1)]
    [InlineData("search-after", 2)]
    [InlineData("search-after", 3)]
    public async Task BuildAsync_WithUnmappedId_ReloadsMappingWithoutBlockingCaller(string operation, int blockedReload)
    {
        // Arrange: the id tiebreaker looks up the unmapped id three times, and one of those reloads is held.
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { IdField = "other", BlockDiscovery = true, RequestsBeforeBlocking = blockedReload * 2 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        index.MappingResolver.UnmappedFieldRefreshInterval = TimeSpan.FromTicks(1);
        await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        var (builder, context) = CreateBuilder(index, operation, "dynamic");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => builder.BuildAsync(context));

        // Assert
        Assert.Equal(0, invoker.SyncRequests);
        var sorts = Assert.IsType<List<SortOptions>>(context.Data[SortQueryBuilder.SortFieldsKey]);
        Assert.Equal(["dynamic", "Id"], sorts.Select(s => s.Field!.Field.Name));
    }

    [Theory]
    [InlineData("filter")]
    [InlineData("search")]
    [InlineData("sort")]
    public async Task BuildAsync_WithPendingFieldResolver_ReturnsWithoutBlockingCaller(string expression)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        var query = new RepositoryQuery<MappingDocument>();
        if (expression is "filter")
            query.FilterExpression("alias:value");
        else if (expression is "search")
            query.SearchExpression("alias:value");
        else
            query.SortExpression("alias");

        var context = new QueryBuilderContext<MappingDocument>(query, new CommandOptions<MappingDocument>().ElasticIndex(index));
        var builder = new FieldResolverQueryBuilder(async (_, _) =>
        {
            invoker.BlockedRequestStarted.TrySetResult();
            await invoker.ReleaseBlockedRequest.Task;
            return "dynamic";
        });

        // Act & Assert
        await AssertCallerIsNotBlockedAsync(invoker, () => builder.BuildAsync(context));
    }

    [Theory]
    [InlineData(false, "include")]
    [InlineData(false, "exclude")]
    [InlineData(false, "default-exclude")]
    [InlineData(true, "include")]
    [InlineData(true, "exclude")]
    [InlineData(true, "default-exclude")]
    public async Task GetByIdAsync_WithColdMapping_ReturnsWithoutBlockingCaller(bool multiple, string restriction)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var repository = new MappingRepository(index, defaultExclude: restriction is "default-exclude" ? "DYNAMIC" : null);
        var options = new CommandOptions<MappingDocument>();
        if (restriction is "include")
            options.Include("DYNAMIC");
        else if (restriction is "exclude")
            options.Exclude("DYNAMIC");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => GetDocumentAsync(repository, options, multiple));

        // Assert
        Assert.Equal(0, invoker.SyncRequests);
        Assert.Equal(3, invoker.Requests.Count);
        Assert.Contains(restriction is "include" ? "_source_includes=dynamic" : "_source_excludes=dynamic", invoker.Requests[^1].Query);
    }

    [Theory]
    [InlineData(false, "include")]
    [InlineData(false, "required")]
    [InlineData(true, "include")]
    [InlineData(true, "required")]
    public async Task GetByIdAsync_WithUnmappedField_ReloadsMappingWithoutBlockingCaller(bool multiple, string restriction)
    {
        // Arrange: the mapping is loaded, and the reload for the unmapped field is held.
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07") { BlockDiscovery = true, RequestsBeforeBlocking = 2 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        using var repository = new MappingRepository(index, requiredField: restriction is "required" ? "missing" : null);
        var options = new CommandOptions<MappingDocument>();
        if (restriction is "include")
            options.Include("missing");
        else
            options.Exclude("dynamic");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => GetDocumentAsync(repository, options, multiple));

        // Assert
        Assert.Equal(0, invoker.SyncRequests);
        Assert.Equal(5, invoker.Requests.Count);
        Assert.Contains(restriction is "include" ? "_source_includes=missing" : "_source_excludes=dynamic", invoker.Requests[^1].Query);
        Assert.DoesNotContain(Log.LogEntries, entry => entry.Message.Contains("Unable to resolve mapping", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithColdMappingAndUnmappedField_LoadsMappingOnce(bool multiple)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var repository = new MappingRepository(index);

        // Act
        await GetDocumentAsync(repository, new CommandOptions<MappingDocument>().Include("missing"), multiple);

        // Assert
        Assert.Equal(3, invoker.Requests.Count);
        Assert.Contains("_source_includes=missing", invoker.Requests[^1].Query);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithFieldAddedByOverride_ResolvesField(bool multiple)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var repository = new MappingRepository(index, includeAddedByOverride: "DYNAMIC");

        // Act
        await GetDocumentAsync(repository, new CommandOptions<MappingDocument>().Include("ID"), multiple);

        // Assert
        Assert.Contains("_source_includes=id,dynamic", Uri.UnescapeDataString(invoker.Requests[^1].Query));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithExpressionsThatDifferOnlyByVariableValue_KeepsIncludeAndExclude(bool multiple)
    {
        // Arrange: both expressions capture a variable named key, so the client considers the two fields equal.
        static Field DataField(string key) => Infer.Field<MappingDocument>(d => d.Data[key]);
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var repository = new MappingRepository(index);
        var options = new CommandOptions<MappingDocument>().Include(DataField("address")).Exclude(DataField("address.zip"));

        // Act
        await GetDocumentAsync(repository, options, multiple);

        // Assert
        Assert.Contains("_source_includes=data.address&", invoker.Requests[^1].Query);
        Assert.Contains("_source_excludes=data.address.zip", invoker.Requests[^1].Query);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithOptionsUsedByAnotherRepositoryMeanwhile_ResolvesFieldFromOwnIndex(bool multiple)
    {
        // Arrange: before the first repository builds its request, the second one uses the same options with another mapping.
        var options = new CommandOptions<MappingDocument>().Include("DYNAMIC");
        using var otherInvoker = new MappingRequestInvoker("others-v1-2026.09.07") { DynamicField = "Dynamic" };
        using var otherConfiguration = new MappingConfiguration(otherInvoker, Log);
        using var otherIndex = new DailyIndex(otherConfiguration, "others");
        using var otherRepository = new MappingRepository(otherIndex);
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new DailyIndex(configuration, "events");
        using var repository = new MappingRepository(index) { BeforeConfigureRequest = () => GetDocumentAsync(otherRepository, options, multiple).GetAwaiter().GetResult() };

        // Act
        await GetDocumentAsync(repository, options, multiple);

        // Assert
        Assert.Contains("_source_includes=Dynamic", otherInvoker.Requests[^1].Query);
        Assert.Contains("_source_includes=dynamic", invoker.Requests[^1].Query);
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

    [Fact]
    public void GetMapping_WithSynchronousLoaderOverride_LoadsMappingOnCallingThread()
    {
        // Arrange
        using var invoker = new MappingRequestInvoker("events-v1-2026.09.07");
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new SynchronousMappingIndex(configuration);

        // Act
        var mapping = index.MappingResolver.GetMapping("dynamic");

        // Assert
        Assert.IsType<KeywordProperty>(mapping?.Property);
        Assert.Equal(2, invoker.SyncRequests);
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

    private static (IElasticQueryBuilder Builder, QueryBuilderContext<MappingDocument> Context) CreateBuilder(DailyIndex index, string operation, string field)
    {
        var query = new RepositoryQuery<MappingDocument>();
        var options = new CommandOptions<MappingDocument>().ElasticIndex(index);
        var sorts = new List<SortOptions>();
        IElasticQueryBuilder builder;
        switch (operation)
        {
            case "sort":
                query.Sort(field);
                builder = new SortQueryBuilder();
                break;
            case "condition":
                query.FieldEquals("dynamic", "value");
                options.QueryFieldResolver((_, _) => Task.FromResult<string?>(field));
                builder = new FieldConditionsQueryBuilder();
                break;
            case "contains-condition":
            case "not-contains-condition":
                query.FieldCondition("dynamic", operation is "contains-condition" ? ComparisonOperator.Contains : ComparisonOperator.NotContains, "value");
                options.QueryFieldResolver((_, _) => Task.FromResult<string?>(field));
                builder = new FieldConditionsQueryBuilder();
                break;
            case "include":
                query.Include(field);
                builder = new FieldIncludesQueryBuilder();
                break;
            case "exclude":
                query.Exclude(field);
                builder = new FieldIncludesQueryBuilder();
                break;
            case "required":
                query.Exclude("dynamic");
                options.RequiredFields([field]);
                builder = new FieldIncludesQueryBuilder();
                break;
            case "date-range":
                query.DateRange(DateTime.UtcNow.AddDays(-1), DateTime.UtcNow, field);
                builder = new DateRangeQueryBuilder();
                break;
            case "default-sort":
                sorts.Add(new FieldSort { Field = field });
                builder = new DefaultSortQueryBuilder();
                break;
            case "search-after":
                sorts.Add(new FieldSort { Field = field });
                options.SearchAfterPaging();
                builder = new SearchAfterQueryBuilder();
                break;
            case "filter-expression":
                query.FilterExpression($"{field}:value");
                builder = index.QueryBuilder;
                break;
            case "sort-expression":
                query.SortExpression(field);
                builder = new ExpressionQueryBuilder();
                break;
            default:
                query.SortExpression("alias");
                builder = new FieldResolverQueryBuilder((_, _) => Task.FromResult<string?>(field));
                break;
        }

        var context = new QueryBuilderContext<MappingDocument>(query, options);
        if (sorts.Count > 0)
            context.Data[SortQueryBuilder.SortFieldsKey] = sorts;

        return (builder, context);
    }

    private async Task AssertCallerIsNotBlockedAsync(MappingRequestInvoker invoker, Func<Task> operation)
    {
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var invocation = Task.Run(async () =>
        {
            var pending = operation();
            returned.TrySetResult();
            await pending;
        }, TestCancellationToken);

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
    }

    private static async Task GetDocumentAsync(MappingRepository repository, ICommandOptions options, bool multiple)
    {
        var document = multiple
            ? Assert.Single(await repository.GetByIdsAsync(new Ids(MappingDocument.ExistingId), options))
            : await repository.GetByIdAsync(MappingDocument.ExistingId, options);

        Assert.Equal(MappingDocument.ExistingId, document?.Id);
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

    private sealed class SynchronousMappingIndex(IElasticConfiguration configuration) : DailyIndex<MappingDocument>(configuration, "events")
    {
        protected override ElasticMappingResolver CreateMappingResolver()
        {
            return ElasticMappingResolver.Create<MappingDocument>(ConfigureIndexMapping, Configuration.Client.Infer, GetLatestIndexMapping, _logger);
        }
    }

    private sealed class MappingDocument : IIdentity
    {
        public const string ExistingId = "68bcc8800000000000000001";

        public string Id { get; set; } = null!;
        public IDictionary<string, object> Data { get; set; } = null!;
    }

    private sealed class MappingRepository : ElasticReadOnlyRepositoryBase<MappingDocument>
    {
        private readonly string? _includeAddedByOverride;

        public Action? BeforeConfigureRequest { get; init; }

        public MappingRepository(IIndex index, string? defaultExclude = null, string? requiredField = null, string? includeAddedByOverride = null) : base(index)
        {
            _includeAddedByOverride = includeAddedByOverride;
            if (defaultExclude is not null)
                AddDefaultExclude(defaultExclude);
            if (requiredField is not null)
                AddRequiredField(requiredField);
        }

        protected override void ConfigureGetRequest(GetRequest request, ICommandOptions options)
        {
            BeforeConfigureRequest?.Invoke();
            base.ConfigureGetRequest(request, AddInclude(options));
        }

        protected override void ConfigureMultiGetRequest(MultiGetRequestDescriptor request, ICommandOptions options)
        {
            BeforeConfigureRequest?.Invoke();
            base.ConfigureMultiGetRequest(request, AddInclude(options));
        }

        private ICommandOptions AddInclude(ICommandOptions options)
        {
            return _includeAddedByOverride is null ? options : options.Include(_includeAddedByOverride);
        }
    }

    private sealed class MappingConfiguration(MappingRequestInvoker invoker, ILoggerFactory loggerFactory) : ElasticConfiguration(loggerFactory: loggerFactory)
    {
        protected override ElasticsearchClient CreateElasticClient() => new(new ElasticsearchClientSettings(
            new SingleNodePool(new Uri("http://localhost:9200")), invoker).DisablePing().MaximumRetries(0));
    }

    /// <summary>Answers names-and-aliases discovery, mapping and get requests in memory, recording which client path made them.</summary>
    private sealed class MappingRequestInvoker(params string[] indexNames)
        : InMemoryRequestInvoker([], 200, headers: new Dictionary<string, IEnumerable<string>> { { "x-elastic-product", ["Elasticsearch"] } }), IRequestInvoker
    {
        public int DiscoveryStatusCode { get; set; } = 200;
        public int MappingStatusCode { get; set; } = 200;
        public bool BlockDiscovery { get; init; }
        public bool BlockMapping { get; init; }
        public int RequestsBeforeBlocking { get; init; }
        public string IdField { get; init; } = "id";
        public string DynamicField { get; init; } = "dynamic";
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
            if (IsGetRequest(uri) || Requests.Count <= RequestsBeforeBlocking || !(IsMappingRequest(uri) ? BlockMapping : BlockDiscovery))
                return Task.CompletedTask;

            BlockedRequestStarted.TrySetResult();
            return ReleaseBlockedRequest.Task;
        }

        private (byte[] Body, int StatusCode) GetResponse(Uri uri)
        {
            if (IsGetRequest(uri))
            {
                string document = $$$"""{"_index":"{{{indexNames[^1]}}}","_id":"{{{MappingDocument.ExistingId}}}","found":true,"_source":{"id":"{{{MappingDocument.ExistingId}}}"}}""";
                return (Encoding.UTF8.GetBytes(IsMultiGetRequest(uri) ? $$"""{"docs":[{{document}}]}""" : document), 200);
            }

            int statusCode = IsMappingRequest(uri) ? MappingStatusCode : DiscoveryStatusCode;
            if (statusCode is not 200)
                return (Encoding.UTF8.GetBytes($$"""{"error":{"type":"test_failure","reason":"test failure"},"status":{{statusCode}}}"""), statusCode);

            string[] names = IsMappingRequest(uri) ? [uri.AbsolutePath.Split('/')[1]] : indexNames;
            string index = IsMappingRequest(uri) ? $$"""{"mappings":{"properties":{"{{IdField}}":{"type":"keyword"},"{{DynamicField}}":{"type":"keyword"} } } }""" : """{"aliases":{}}""";
            return (Encoding.UTF8.GetBytes($"{{{String.Join(',', names.Select(name => $"\"{name}\":{index}"))}}}"), statusCode);
        }

        private static bool IsGetRequest(Uri uri) => IsMultiGetRequest(uri) || uri.AbsolutePath.Contains("/_doc/", StringComparison.Ordinal);

        private static bool IsMultiGetRequest(Uri uri) => uri.AbsolutePath.EndsWith("/_mget", StringComparison.Ordinal);

        private static bool IsMappingRequest(Uri uri) => uri.AbsolutePath.EndsWith("/_mapping", StringComparison.Ordinal);
    }
}
