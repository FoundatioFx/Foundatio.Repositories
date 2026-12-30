using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Exceptions;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class IndexCompatibilityReaderTests
{
    private const string ServerInfo = """{"version":{"number":"9.5.0"}}""";
    private const string PrivilegesPath = "/_security/user/_has_privileges";

    [Theory]
    [InlineData("8537000", 8, true)]
    [InlineData("9107000", 9, false)]
    public async Task GetIndexCompatibilityAsync_WithCreatedVersion_ReportsWhetherReindexIsRequired(string created, int createdMajor, bool requiresReindex)
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : IndexJson(("events", created))));
        configuration.AddIndex(new Index<object>(configuration, "events"));

        // Act
        var result = Assert.Single(await configuration.GetIndexCompatibilityAsync(cancellationToken: TestContext.Current.CancellationToken));

        // Assert
        Assert.Equal(createdMajor, result.CreatedMajor);
        Assert.Equal(9, result.ServerMajor);
        Assert.Equal(requiresReindex, result.RequiresReindex);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithManyPartitions_SendsOneRequestPerConfiguredIndexPlusTwo()
    {
        // Arrange
        var partitions = Enumerable.Range(0, 100).Select(day => ($"events-v1-{new DateTime(2024, 1, 1).AddDays(day):yyyy.MM.dd}", "8537000")).ToArray();
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : path.Contains("events") ? IndexJson(partitions) : IndexJson(("settings", "9107000"))));
        configuration.AddIndex(new DailyIndex<object>(configuration, "events"));
        configuration.AddIndex(new Index<object>(configuration, "settings"));

        // Act
        var results = await configuration.GetIndexCompatibilityAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(101, results.Count);
        Assert.Equal(4, configuration.RequestCount);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenConfiguredIndexesShareAPhysicalIndex_ReturnsItOnce()
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : IndexJson(("events-v1", "9107000"))));
        configuration.AddIndex(new VersionedIndex<object>(configuration, "events"));
        configuration.AddIndex(new Index<object>(configuration, "events-v1"));

        // Act
        var results = await configuration.GetIndexCompatibilityAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        Assert.Single(results);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithIndexThatDoesNotDeriveFromIndex_ReportsItsPhysicalIndexes()
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => (200, path is "/" ? ServerInfo : path.Contains("events")
            ? IndexJson(("events-v1", "8537000"), ("events-v2-2024.01.15", "9107000"), ("events-video", "8537000"))
            : IndexJson(("settings", "8537000"))));
        configuration.AddIndex(IndexDecorator.Create(new DailyIndex<object>(configuration, "events", 2)));
        configuration.AddIndex(new Index<object>(configuration, "settings"));

        // Act
        var results = await configuration.GetIndexCompatibilityAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(["events-v1", "events-v2-2024.01.15", "settings"], results.Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenCredentialsCannotSeeEveryIndex_ThrowsRepositoryException()
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => (200, path switch
        {
            "/" => ServerInfo,
            PrivilegesPath => PrivilegesJson(("events", false), ("events-v*", true)),
            _ => IndexJson(("events-v1", "9107000"))
        }));
        configuration.AddIndex(new VersionedIndex<object>(configuration, "events"));

        // Act & Assert
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.GetIndexCompatibilityAsync(cancellationToken: TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData("/")]
    [InlineData("/events")]
    [InlineData(PrivilegesPath)]
    public async Task GetIndexCompatibilityAsync_WhenARequestIsDenied_ThrowsRepositoryException(string deniedPath)
    {
        // Arrange
        using var configuration = new StubElasticConfiguration(path => String.Equals(path, deniedPath)
            ? (403, """{"error":{"type":"security_exception","reason":"unauthorized"},"status":403}""")
            : (200, path is "/" ? ServerInfo : IndexJson(("events", "9107000"))));
        using var index = new Index<object>(configuration, "events");

        // Act & Assert
        await Assert.ThrowsAsync<RepositoryException>(() => index.GetIndexCompatibilityAsync(TestContext.Current.CancellationToken));
    }

    private static string IndexJson(params (string Name, string Created)[] indexes)
    {
        return JsonSerializer.Serialize(indexes.ToDictionary(i => i.Name, i => new
        {
            aliases = new { },
            settings = new { index = new { version = new { created = i.Created } } }
        }));
    }

    private static string PrivilegesJson(params (string Name, bool IsGranted)[] indexes)
    {
        return JsonSerializer.Serialize(new
        {
            username = "test",
            has_all_requested = indexes.All(i => i.IsGranted),
            cluster = new { },
            index = indexes.ToDictionary(i => i.Name, i => new { view_index_metadata = i.IsGranted }),
            application = new { }
        });
    }

    /// <summary>
    /// Implements <see cref="IIndex" /> without deriving from <see cref="Configuration.Index" />.
    /// </summary>
    internal class IndexDecorator : DispatchProxy
    {
        private IIndex _index = null!;

        public static IIndex Create(IIndex index)
        {
            var decorator = Create<IIndex, IndexDecorator>();
            ((IndexDecorator)(object)decorator)._index = index;
            return decorator;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) => targetMethod!.Invoke(_index, args);
    }

    /// <summary>
    /// Answers requests in memory, because a live cluster cannot create an index with an older version.
    /// </summary>
    internal sealed class StubElasticConfiguration(Func<string, (int StatusCode, string Body)> respond) : ElasticConfiguration, IRequestInvoker
    {
        private static readonly Dictionary<string, IEnumerable<string>> _headers = new() { ["x-elastic-product"] = ["Elasticsearch"] };

        public int RequestCount { get; private set; }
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
            RequestCount++;
            var (statusCode, body) = respond(path);
            if (path is PrivilegesPath && statusCode is 200 && !body.Contains("has_all_requested"))
                body = PrivilegesJson();
            return new InMemoryRequestInvoker(Encoding.UTF8.GetBytes(body), statusCode, null, "application/json", _headers);
        }
    }
}
