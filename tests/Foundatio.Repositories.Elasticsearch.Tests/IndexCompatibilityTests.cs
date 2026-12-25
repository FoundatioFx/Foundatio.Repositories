using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Exceptions;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class IndexCompatibilityTests : ElasticRepositoryTestBase
{
    private const string ServerInfo = """{"version":{"number":"9.5.0"}}""";
    private readonly string _name = $"compat-{Guid.NewGuid():N}";

    public IndexCompatibilityTests(ITestOutputHelper output) : base(output) { }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithVersionedIndex_ReturnsRetainedVersionsAndErrorIndexes()
    {
        // Arrange
        using var index = new VersionedIndex<object>(_configuration, _name, 2);
        await using var _ = await CreateIndexesAsync($"{_name}-v1", $"{_name}-v2", $"{_name}-v2-error", $"{_name}-v1-other", $"{_name}-viewers");

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([$"{_name}-v1", $"{_name}-v2", $"{_name}-v2-error"], results.Select(r => r.Name).Order());
        Assert.All(results, r =>
        {
            Assert.Equal(r.ServerMajor, r.CreatedMajor);
            Assert.False(r.RequiresReindex);
        });
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithTimeSeriesIndex_ReturnsEveryPartitionOnDisk()
    {
        // Arrange
        using var index = new MonthlyIndex<object>(_configuration, _name, 2) { MaxIndexAge = TimeSpan.FromDays(31) };
        string closed = $"{_name}-v2-2020.01";
        string hidden = $"{_name}-v2-2020.02";
        string retainedDaily = $"{_name}-v1-2019.12.31";
        await using var _ = await CreateIndexesAsync(closed, hidden, retainedDaily);
        Assert.True((await _client.Indices.CloseAsync(closed, TestCancellationToken)).IsValidResponse);
        Assert.True((await _client.Indices.PutSettingsAsync(hidden, s => s.Settings(i => i.Hidden(true)), TestCancellationToken)).IsValidResponse);

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([retainedDaily, closed, hidden], results.Select(r => r.Name).Order());
    }

    [Theory]
    [InlineData("plain", "")]
    [InlineData("versioned", "-v1")]
    [InlineData("daily", "-v1-2024.01.15")]
    public async Task GetIndexCompatibilityAsync_WhenReplacementUsesOriginalNameAsAlias_ReturnsPhysicalIndex(string kind, string suffix)
    {
        // Arrange
        using Configuration.Index index = kind switch
        {
            "versioned" => new VersionedIndex<object>(_configuration, _name),
            "daily" => new DailyIndex<object>(_configuration, _name),
            _ => new Index<object>(_configuration, _name)
        };
        string physicalName = $"replacement-{_name}";
        await using var _ = await CreateIndexesAsync(physicalName);
        var aliasResponse = await _client.Indices.PutAliasAsync(physicalName, $"{_name}{suffix}", TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse, aliasResponse.GetErrorMessage());

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal(physicalName, Assert.Single(results).Name);
    }

    [Theory]
    [InlineData("versioned", "-v1", "-v1-es8")]
    [InlineData("versioned", "-v1", "-restored")]
    [InlineData("versioned", "-v1", "")]
    [InlineData("daily", "-v1-2024.01.15", "-restored")]
    public async Task GetIndexCompatibilityAsync_WhenIndexInUseHasAnotherName_ReturnsItWithRetainedIndexes(string kind, string retainedSuffix, string inUseSuffix)
    {
        // Arrange
        using VersionedIndex index = kind is "daily" ? new DailyIndex<object>(_configuration, _name, 2) : new VersionedIndex<object>(_configuration, _name, 2);
        string retained = $"{_name}{retainedSuffix}";
        string inUse = $"{_name}{inUseSuffix}";
        string unrelated = $"{_name}-archive";
        await using var _ = await CreateIndexesAsync(retained, inUse, unrelated);
        if (inUse != index.Name)
        {
            var aliasResponse = await _client.Indices.PutAliasAsync(inUse, index.Name, TestCancellationToken);
            Assert.True(aliasResponse.IsValidResponse, aliasResponse.GetErrorMessage());
        }

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal(new[] { retained, inUse }.Order(StringComparer.Ordinal), results.Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenAnotherIndexIsNamedLikeAVersion_ReportsEachPhysicalIndexOnce()
    {
        // Arrange
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, _name, 2);
        var other = new DailyIndex(configuration, $"{_name}-v2");
        configuration.AddIndex(index);
        configuration.AddIndex(other);

        string partition = $"{_name}-v2-2024.01.15";
        string otherPartition = $"{_name}-v2-v1-2024.01.15";
        string otherReplacement = $"replacement-{_name}";
        await using var _ = await CreateIndexesAsync(partition, otherPartition, otherReplacement);
        await AddAliasesAsync(otherReplacement, other.Name, $"{_name}-v2-v1-2024.01.16");

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);
        var otherResults = await other.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([partition], results.Select(r => r.Name));
        Assert.Equal([otherPartition, otherReplacement], otherResults.Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithNoPhysicalIndexes_ReturnsEmpty()
    {
        // Arrange
        using var plain = new Index<object>(_configuration, _name);
        using var versioned = new VersionedIndex<object>(_configuration, _name);

        // Act & Assert
        Assert.Empty(await plain.GetIndexCompatibilityAsync(TestCancellationToken));
        Assert.Empty(await versioned.GetIndexCompatibilityAsync(TestCancellationToken));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenCanceled_ThrowsOperationCanceledException()
    {
        // Arrange
        using var index = new Index<object>(_configuration, _name);

        // Act & Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => index.GetIndexCompatibilityAsync(new CancellationToken(true)));
    }

    [Theory]
    [InlineData("7172899", 7, true)]
    [InlineData("8537000", 8, true)]
    [InlineData("9107000", 9, false)]
    public async Task GetIndexCompatibilityAsync_WithCreatedVersion_ReportsWhetherReindexIsRequired(string created, int createdMajor, bool requiresReindex)
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : IndexJson(("events", created))));
        using var index = new Index<object>(configuration, "events");

        // Act
        var result = Assert.Single(await index.GetIndexCompatibilityAsync(TestCancellationToken));

        // Assert
        Assert.Equal(createdMajor, result.CreatedMajor);
        Assert.Equal(9, result.ServerMajor);
        Assert.Equal(requiresReindex, result.RequiresReindex);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithManyPartitions_SendsTwoRequests()
    {
        // Arrange
        var partitions = Enumerable.Range(0, 100).Select(day => ($"events-v1-{new DateTime(2024, 1, 1).AddDays(day):yyyy.MM.dd}", "8537000")).ToArray();
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : IndexJson(partitions)));
        using var index = new DailyIndex<object>(configuration, "events");

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal(100, results.Count);
        Assert.Equal(["/", "/events,events-v*"], configuration.Requests);
    }

    [Theory]
    [InlineData("/")]
    [InlineData("/events")]
    public async Task GetIndexCompatibilityAsync_WhenCredentialsLackAccess_ThrowsRepositoryException(string deniedPath)
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => path == deniedPath
            ? (403, """{"error":{"type":"security_exception","reason":"action is unauthorized for API key"},"status":403}""")
            : (200, path is "/" ? ServerInfo : IndexJson(("events", "9107000"))));
        using var index = new Index<object>(configuration, "events");

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => index.GetIndexCompatibilityAsync(TestCancellationToken));

        // Assert
        Assert.Contains("action is unauthorized for API key", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(configuration.Queries, query => query.Contains("ignore_unavailable=true", StringComparison.Ordinal));
    }

    private static string IndexJson(params (string Name, string Created)[] indexes)
    {
        return JsonSerializer.Serialize(indexes.ToDictionary(i => i.Name, i => new
        {
            aliases = new { },
            settings = new { index = new { version = new { created = i.Created } } }
        }));
    }

    /// <summary>
    /// Answers requests in memory, because a live cluster cannot create an index with an older version.
    /// </summary>
    internal sealed class StubElasticConfiguration(Func<string, (int StatusCode, string Body)> respond) : ElasticConfiguration, IRequestInvoker
    {
        private static readonly Dictionary<string, IEnumerable<string>> _headers = new() { ["x-elastic-product"] = ["Elasticsearch"] };

        public List<string> Requests { get; } = [];
        public List<string> Queries { get; } = [];
        ResponseFactory IRequestInvoker.ResponseFactory => new InMemoryRequestInvoker().ResponseFactory;

        protected override ElasticsearchClient CreateElasticClient()
        {
            return new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://stub:9200")), this));
        }

        TResponse IRequestInvoker.Request<TResponse>(Endpoint endpoint, BoundConfiguration configuration, PostData? postData)
        {
            return CreateInvoker(endpoint).Request<TResponse>(endpoint, configuration, postData);
        }

        Task<TResponse> IRequestInvoker.RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration configuration, PostData? postData, CancellationToken cancellationToken)
        {
            return CreateInvoker(endpoint).RequestAsync<TResponse>(endpoint, configuration, postData, cancellationToken);
        }

        private InMemoryRequestInvoker CreateInvoker(Endpoint endpoint)
        {
            string path = Uri.UnescapeDataString(endpoint.Uri.AbsolutePath);
            Requests.Add(path);
            Queries.Add(Uri.UnescapeDataString(endpoint.Uri.Query));
            var (statusCode, body) = respond(path);
            return new InMemoryRequestInvoker(Encoding.UTF8.GetBytes(body), statusCode, null, "application/json", _headers);
        }
    }
}
