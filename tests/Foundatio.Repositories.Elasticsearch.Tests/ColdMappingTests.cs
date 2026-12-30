using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public class ColdMappingTests(ITestOutputHelper output) : TestWithLoggingBase(output)
{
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
        using var invoker = new MappingRequestInvoker { BlockMapping = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        var (builder, context) = CreateBuilder(index, operation, "dynamic");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => builder.BuildAsync(context));

        // Assert
        Assert.Single(invoker.Requests);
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
        using var invoker = new MappingRequestInvoker { BlockMapping = true, RequestsBeforeBlocking = blockedReload };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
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
    }

    [Theory]
    [InlineData("filter")]
    [InlineData("search")]
    [InlineData("sort")]
    public async Task BuildAsync_WithPendingFieldResolver_ReturnsWithoutBlockingCaller(string expression)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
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
        using var invoker = new MappingRequestInvoker { BlockMapping = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        using var repository = new MappingRepository<MappingDocument>(index, defaultExclude: restriction is "default-exclude" ? "DYNAMIC" : null);
        var options = new CommandOptions<MappingDocument>();
        if (restriction is "include")
            options.Include("DYNAMIC");
        else if (restriction is "exclude")
            options.Exclude("DYNAMIC");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => GetDocumentAsync(repository, options, multiple));

        // Assert
        Assert.Equal(2, invoker.Requests.Count);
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
        using var invoker = new MappingRequestInvoker { BlockMapping = true, RequestsBeforeBlocking = 1 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        using var repository = new MappingRepository<MappingDocument>(index, requiredField: restriction is "required" ? "missing" : null);
        var options = new CommandOptions<MappingDocument>();
        if (restriction is "include")
            options.Include("missing");
        else
            options.Exclude("dynamic");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => GetDocumentAsync(repository, options, multiple));

        // Assert
        Assert.Equal(3, invoker.Requests.Count);
        Assert.Contains(restriction is "include" ? "_source_includes=missing" : "_source_excludes=dynamic", invoker.Requests[^1].Query);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithColdMappingAndUnmappedField_ReloadsMappingWithoutBlockingCaller(bool multiple)
    {
        // Arrange: the first load completes, and the reload for the unmapped field is held.
        using var invoker = new MappingRequestInvoker { BlockMapping = true, RequestsBeforeBlocking = 1 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        using var repository = new MappingRepository<MappingDocument>(index);
        var options = new CommandOptions<MappingDocument>().Include("missing");

        // Act
        await AssertCallerIsNotBlockedAsync(invoker, () => GetDocumentAsync(repository, options, multiple));

        // Assert
        Assert.Equal(3, invoker.Requests.Count);
        Assert.Contains("_source_includes=missing", invoker.Requests[^1].Query);
    }

    [Fact]
    public async Task BuildAsync_WithOptionsUsedByAnotherOperationMeanwhile_KeepsRequiredFields()
    {
        // Arrange
        using var invoker = new MappingRequestInvoker { BlockMapping = true, RequestsBeforeBlocking = 1 };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        await index.MappingResolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken);
        var (builder, context) = CreateBuilder(index, "required", "missing");

        // Act: every operation registers its repository's required fields on the options, here while the first one awaits a mapping.
        var pending = builder.BuildAsync(context);
        await invoker.BlockedRequestStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        context.Options.RequiredFields(["other"]);
        invoker.ReleaseBlockedRequest.TrySetResult();
        await pending;

        // Assert
        Assert.Equal(["missing", "other"], context.Options.GetRequiredFields().Select(f => f.Name));
    }

    [Theory]
    [InlineData("find")]
    [InlineData("find-one")]
    [InlineData("count")]
    [InlineData("exists")]
    [InlineData("remove")]
    [InlineData("patch")]
    public async Task Operation_WhenQueryChangesDuringMappingLoad_UsesOriginalQuery(string operation)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker { BlockMapping = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<MappingDocument>(index);
        var query = new RepositoryQuery<MappingDocument>().Sort("dynamic").FilterExpression("tenant:original").FieldEquals("dynamic", "original");

        // Act
        Task pending = operation switch
        {
            "find" => repository.FindAsync(query),
            "find-one" => repository.FindOneAsync(query),
            "count" => repository.CountAsync(query),
            "exists" => repository.ExistsAsync(query),
            "remove" => repository.RemoveAllAsync(query),
            _ => repository.PatchAllAsync(query, new ScriptPatch("ctx._source.dynamic = 'patched'"))
        };
        await WaitForBlockedRequestAsync(invoker, pending);
        query.FilterExpression("tenant:changed").FieldEquals("dynamic", "changed");
        invoker.ReleaseBlockedRequest.TrySetResult();
        await pending;

        // Assert
        string body = Assert.Single(configuration.Bodies, b => b.Contains("tenant"));
        Assert.Contains("original", body);
        Assert.DoesNotContain("changed", body);
    }

    [Theory]
    [InlineData("find")]
    [InlineData("find-one")]
    [InlineData("count")]
    [InlineData("exists")]
    [InlineData("batch")]
    [InlineData("remove")]
    [InlineData("patch")]
    public async Task Operation_WhenOptionsAreSharedDuringMappingLoad_KeepsSoftDeleteFilter(string operation)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker { BlockMapping = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<SoftDeleteDocument>(index);
        using var otherRepository = new MappingRepository<MappingDocument>(index, requiredField: "other");
        var query = new RepositoryQuery<SoftDeleteDocument>().Sort("dynamic").FieldEquals("dynamic", "first").Exclude("excluded");
        var options = new CommandOptions();

        // Act
        Task pending = operation switch
        {
            "find" => repository.FindAsync(query, options),
            "find-one" => repository.FindOneAsync(query, options),
            "count" => repository.CountAsync(query, options),
            "exists" => repository.ExistsAsync(query, options),
            "batch" => repository.BatchProcessAsync(query, _ => Task.FromResult(true), options),
            "remove" => repository.RemoveAllAsync(query, options),
            _ => repository.PatchAllAsync(query, new ScriptPatch("ctx._source.dynamic = 'patched'"), options)
        };
        await WaitForBlockedRequestAsync(invoker, pending);
        var other = otherRepository.CountAsync(new RepositoryQuery<MappingDocument>(), options);
        invoker.ReleaseBlockedRequest.TrySetResult();
        await Task.WhenAll(pending, other);

        // Assert
        Assert.Contains("isDeleted", Assert.Single(configuration.Bodies, b => b.Contains("first")));
        Assert.Empty(options.Values);
    }

    [Theory]
    [InlineData("get")]
    [InlineData("get-multiple")]
    [InlineData("exists")]
    public async Task Operation_WithId_KeepsCallerOptionsUnchanged(string operation)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        using var repository = new MappingRepository<MappingDocument>(index);
        var options = new CommandOptions<MappingDocument>();

        // Act
        if (operation is "exists")
            await repository.ExistsAsync(MappingDocument.ExistingId, options);
        else
            await GetDocumentAsync(repository, options, operation is "get-multiple");

        // Assert
        Assert.Empty(options.Values);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsync_WhenRelatedQueryChangesDuringMappingLoad_UsesOriginalQuery(bool isChild)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker { BlockMapping = true };
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<MappingDocument>(index);
        var related = new RepositoryQuery<SoftDeleteDocument>().FilterExpression("tenant:original");
        var query = new RepositoryQuery<MappingDocument>().Sort("dynamic");
        query = isChild ? query.ChildQuery(related) : query.ParentQuery(related);

        // Act
        var pending = repository.FindAsync(query);
        await WaitForBlockedRequestAsync(invoker, pending);
        related.FilterExpression("tenant:changed");
        invoker.ReleaseBlockedRequest.TrySetResult();
        await pending;

        // Assert
        Assert.Contains("original", Assert.Single(configuration.Bodies, b => b.Contains("tenant")));
    }

    [Fact]
    public async Task PatchAllAsync_WhenQueryChangesDuringIndexSetup_UsesOriginalQuery()
    {
        // Arrange
        var setup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration, setup.Task);
        using var repository = new MappingRepository<MappingDocument>(index);
        var query = new RepositoryQuery<MappingDocument>().FilterExpression("tenant:original");

        // Act
        var pending = repository.PatchAllAsync(query, new ScriptPatch("ctx._source.dynamic = 'patched'"));
        query.FilterExpression("tenant:changed");
        setup.SetResult();
        await pending;

        // Assert
        Assert.Contains("original", Assert.Single(configuration.Bodies, b => b.Contains("tenant")));
    }

    [Theory]
    [InlineData("remove", false)]
    [InlineData("remove", true)]
    [InlineData("script-patch", false)]
    [InlineData("script-patch", true)]
    [InlineData("action-patch", false)]
    [InlineData("action-patch", true)]
    public async Task Operation_WithNullQuery_ThrowsWithoutChangingDocuments(string operation, bool useCache)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<MappingDocument>(index, useCache: useCache);
        IRepositoryQuery query = null!;

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>(() => operation switch
        {
            "remove" => repository.RemoveAllAsync(query),
            "script-patch" => repository.PatchAllAsync(query, new ScriptPatch("ctx._source.dynamic = 'patched'")),
            _ => repository.PatchAllAsync(query, new ActionPatch<MappingDocument>(_ => true))
        });
        Assert.Empty(invoker.Requests);
    }

    [Fact]
    public async Task FindAsync_WithDerivedQuery_PassesSameTypeToQueryBuilder()
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<MappingDocument>(index);

        // Act
        await repository.FindAsync(new TenantQuery { Tenant = "first" });

        // Assert
        Assert.Equal("first", Assert.IsType<TenantQuery>(index.Builder.Source).Tenant);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAllAsync_WithBeforeQueryHandler_PassesTypedQueryAndKeepsItsChanges(bool wrapped)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new ConfiguredIndex(configuration);
        using var repository = new MappingRepository<MappingDocument>(index, useCache: true);
        IRepositoryQuery query = wrapped ? new RepositoryQuery().As<MappingDocument>() : new TenantQuery { Tenant = "first" };
        IRepositoryQuery? received = null;
        repository.BeforeQuery.AddHandler((_, args) =>
        {
            received = args.Query;
            args.Query.Id("from-handler");
            return Task.CompletedTask;
        });

        // Act
        long patched = await repository.PatchAllAsync(query, new ActionPatch<MappingDocument>(_ => true));

        // Assert
        Assert.Equal(1, patched);
        Assert.IsType(query.GetType(), received);
        Assert.Equal((query as TenantQuery)?.Tenant, (received as TenantQuery)?.Tenant);
        Assert.Equal(["from-handler"], repository.InvalidatedQuery?.GetIds());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithNullField_ThrowsArgumentNullException(bool multiple)
    {
        // Arrange
        using var invoker = new MappingRequestInvoker();
        using var configuration = new MappingConfiguration(invoker, Log);
        using var index = new VersionedIndex(configuration, "events");
        using var repository = new MappingRepository<MappingDocument>(index);
        var options = new CommandOptions<MappingDocument>().Include((Field)null!);

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>(() => GetDocumentAsync(repository, options, multiple));
    }

    private static (IElasticQueryBuilder Builder, QueryBuilderContext<MappingDocument> Context) CreateBuilder(VersionedIndex index, string operation, string field)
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

    private async Task WaitForBlockedRequestAsync(MappingRequestInvoker invoker, Task pending)
    {
        var first = await Task.WhenAny(invoker.BlockedRequestStarted.Task, pending).WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        if (first == pending)
            await pending;

        Assert.False(pending.IsCompleted);
    }

    private static async Task GetDocumentAsync(MappingRepository<MappingDocument> repository, ICommandOptions options, bool multiple)
    {
        var document = multiple
            ? Assert.Single(await repository.GetByIdsAsync(new Ids(MappingDocument.ExistingId), options))
            : await repository.GetByIdAsync(MappingDocument.ExistingId, options);

        Assert.Equal(MappingDocument.ExistingId, document?.Id);
    }

    private sealed class MappingDocument : IIdentity
    {
        public const string ExistingId = "68bcc8800000000000000001";

        public string Id { get; set; } = null!;
    }

    private sealed class SoftDeleteDocument : IIdentity, ISupportSoftDeletes
    {
        public string Id { get; set; } = null!;
        public bool IsDeleted { get; set; }
    }

    private sealed class TenantQuery : RepositoryQuery<MappingDocument>
    {
        public string? Tenant { get; init; }
    }

    private sealed class ConfiguredIndex(IElasticConfiguration configuration, Task? setup = null) : VersionedIndex(configuration, "events")
    {
        public RecordingQueryBuilder Builder { get; } = new();

        public override Task ConfigureAsync() => setup ?? Task.CompletedTask;

        protected override void ConfigureQueryBuilder(ElasticQueryBuilder builder) => builder.Register(Builder);
    }

    private sealed class RecordingQueryBuilder : IElasticQueryBuilder
    {
        public IRepositoryQuery? Source { get; private set; }

        public Task BuildAsync<T>(QueryBuilderContext<T> ctx) where T : class, new()
        {
            Source = ctx.Source;
            return Task.CompletedTask;
        }
    }

    private sealed class MappingRepository<T> : ElasticRepositoryBase<T> where T : class, IIdentity, new()
    {
        public IRepositoryQuery? InvalidatedQuery { get; private set; }

        public MappingRepository(IIndex index, string? defaultExclude = null, string? requiredField = null, bool useCache = false) : base(index)
        {
            if (!useCache)
                DisableCache();
            if (defaultExclude is not null)
                AddDefaultExclude(defaultExclude);
            if (requiredField is not null)
                AddRequiredField(requiredField);
        }

        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<T> query)
        {
            InvalidatedQuery = query;
            return base.InvalidateCacheByQueryAsync(query);
        }
    }

    private sealed class MappingConfiguration(MappingRequestInvoker invoker, ILoggerFactory loggerFactory) : ElasticConfiguration(loggerFactory: loggerFactory)
    {
        public ConcurrentQueue<string> Bodies { get; } = [];

        protected override ElasticsearchClient CreateElasticClient() => new(new ElasticsearchClientSettings(
            new SingleNodePool(new Uri("http://localhost:9200")), invoker).DisablePing().MaximumRetries(0)
            .DisableDirectStreaming().OnRequestCompleted(call => Bodies.Enqueue(Encoding.UTF8.GetString(call.RequestBodyInBytes ?? []))));
    }

    /// <summary>Answers mapping and get requests in memory. Mapping requests can be held until the test releases them.</summary>
    private sealed class MappingRequestInvoker()
        : InMemoryRequestInvoker([], 200, headers: new Dictionary<string, IEnumerable<string>> { { "x-elastic-product", ["Elasticsearch"] } }), IRequestInvoker
    {
        public bool BlockMapping { get; init; }
        public int RequestsBeforeBlocking { get; init; }
        public List<Uri> Requests { get; } = [];
        public TaskCompletionSource BlockedRequestStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseBlockedRequest { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public new TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData)
            where TResponse : TransportResponse, new()
        {
            WaitForReleaseAsync(endpoint.Uri).Wait(TimeSpan.FromSeconds(10));
            return BuildResponse<TResponse>(endpoint, boundConfiguration, postData, GetResponse(endpoint.Uri), 200);
        }

        public new async Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration,
            PostData? postData, CancellationToken cancellationToken = default)
            where TResponse : TransportResponse, new()
        {
            await WaitForReleaseAsync(endpoint.Uri).WaitAsync(cancellationToken);
            return await BuildResponseAsync<TResponse>(endpoint, boundConfiguration, postData, cancellationToken, GetResponse(endpoint.Uri), 200);
        }

        private Task WaitForReleaseAsync(Uri uri)
        {
            Requests.Add(uri);
            if (!BlockMapping || !IsMappingRequest(uri) || Requests.Count <= RequestsBeforeBlocking)
                return Task.CompletedTask;

            BlockedRequestStarted.TrySetResult();
            return ReleaseBlockedRequest.Task;
        }

        private static byte[] GetResponse(Uri uri)
        {
            string index = uri.AbsolutePath.Split('/')[1];
            if (IsMappingRequest(uri))
                return Encoding.UTF8.GetBytes($$$"""{"{{{index}}}":{"mappings":{"properties":{"id":{"type":"keyword"},"dynamic":{"type":"keyword"} } } } }""");

            if (uri.AbsolutePath.EndsWith("/_search", StringComparison.Ordinal))
                return Encoding.UTF8.GetBytes($$$"""{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"events","_id":"{{{MappingDocument.ExistingId}}}","_source":{"id":"{{{MappingDocument.ExistingId}}}"},"sort":["1"]}]} }""");

            if (uri.AbsolutePath.EndsWith("/_bulk", StringComparison.Ordinal))
                return Encoding.UTF8.GetBytes($$$"""{"took":1,"errors":false,"items":[{"index":{"_index":"events","_id":"{{{MappingDocument.ExistingId}}}","status":200} }]}""");

            if (uri.AbsolutePath.EndsWith("/_update_by_query", StringComparison.Ordinal))
                return """{"task":"node:1"}"""u8.ToArray();

            if (uri.AbsolutePath.StartsWith("/_tasks/", StringComparison.Ordinal))
                return """{"completed":true,"task":{"node":"node","id":1,"type":"transport","action":"update","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{},"status":{"total":0,"updated":0,"created":0,"deleted":0,"batches":0,"version_conflicts":0,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0}}}"""u8.ToArray();

            string document = $$$"""{"_index":"{{{index}}}","_id":"{{{MappingDocument.ExistingId}}}","found":true,"_source":{"id":"{{{MappingDocument.ExistingId}}}"}}""";
            return Encoding.UTF8.GetBytes(uri.AbsolutePath.EndsWith("/_mget", StringComparison.Ordinal) ? $$"""{"docs":[{{document}}]}""" : document);
        }

        private static bool IsMappingRequest(Uri uri) => uri.AbsolutePath.EndsWith("/_mapping", StringComparison.Ordinal);
    }
}
