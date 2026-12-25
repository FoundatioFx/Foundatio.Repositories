using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;
using HttpMethod = Elastic.Transport.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>Counts how often a write is sent to in-memory nodes. <see cref="DocumentPatchTests"/> checks the stored documents.</summary>
public sealed class WriteOnceTests
{
    private const string Saved = """{"_index":"identity","_id":"1","_version":1,"result":"created","_seq_no":0,"_primary_term":1,"_shards":{"total":1,"successful":1,"failed":0}}""";
    private const string Stored = """{"_index":"identity","_id":"1","_seq_no":0,"_primary_term":1,"found":true,"_source":{"id":"1"}}""";
    private const string Found = """{"took":1,"timed_out":false,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"identity","_id":"1","_source":{"id":"1"}}]}}""";
    private static readonly HttpRequestException _connectionRefused = new(HttpRequestError.ConnectionError, "Connection refused");
    private static readonly HttpRequestException _responseLost = new(HttpRequestError.ResponseEnded, "The response ended prematurely.");

    [Theory]
    [InlineData("Add", 502)]
    [InlineData("Add", 503)]
    [InlineData("Add", 504)]
    [InlineData("Add", null)]
    [InlineData("Save", 502)]
    [InlineData("ScriptPatch", 502)]
    [InlineData("ScriptPatch", 502, "my-pipeline")]
    [InlineData("PartialPatch", 502)]
    [InlineData("PartialPatch", 502, "my-pipeline")]
    [InlineData("ActionPatch", 502)]
    [InlineData("BulkAdd", 502)]
    [InlineData("BulkSave", 502)]
    [InlineData("BulkRemove", 502)]
    [InlineData("BulkScriptPatch", 502)]
    [InlineData("PatchAll", 502)]
    [InlineData("RemoveAll", 502)]
    public async Task WriteAsync_WhenGatewayFailsOrResponseIsLost_SendsWriteOnce(string operation, int? status, string? pipeline = null)
    {
        using var nodes = new FakeNodes(_ => new Answer(status, "{}", status is null ? _responseLost : null));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration, pipeline);

        var exception = await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, operation));

        Assert.Contains($"{status}", exception.Message);
        Assert.Single(nodes.Writes);
        Assert.Single(configuration.Nodes, n => !n.IsAlive);
    }

    [Theory]
    [InlineData("Add", 429, "es_rejected_execution_exception")]
    [InlineData("BulkAdd", 503, "unavailable_shards_exception")]
    [InlineData("ActionPatch", 503, "unavailable_shards_exception")]
    public async Task WriteAsync_WhenRetryAfterRejectionFails_SendsTheRetryOnce(string operation, int status, string errorType)
    {
        int writes = 0;
        using var nodes = new FakeNodes(_ => ++writes is 1
            ? new Answer(status, $$"""{"error":{"type":"{{errorType}}","reason":"injected"},"status":{{status}}}""")
            : new Answer(502, "{}"));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration);

        var exception = await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, operation));

        Assert.Contains("502", exception.Message);
        Assert.Equal(2, nodes.Writes.Count);
    }

    [Fact]
    public async Task RemoveAsync_WhenGatewayFailsAfterDelete_Succeeds()
    {
        int deletes = 0;
        using var nodes = new FakeNodes(_ => ++deletes is 1 ? new Answer(502, "{}") : new Answer(404, """{"_index":"identity","_id":"1","result":"not_found"}"""));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration);

        await repository.RemoveAsync(new Identity { Id = "1" });

        Assert.Equal(["node-1", "node-2"], nodes.Writes);
    }

    [Fact]
    public void Client_SyncCallsOfDerivedRepository_SendWriteOnceAndKeepRequestConfiguration()
    {
        using var nodes = new FakeNodes(_ => new Answer(502, "{}"));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration);

        repository.Client.Create(new CreateRequest<Identity>(new Identity { Id = "1" }, "identity", "1"));
        repository.Client.Update(new UpdateRequest<Identity, Identity>("identity", "1") { RequestConfiguration = new RequestConfiguration { OpaqueId = "mine" } });

        Assert.Equal(2, nodes.Writes.Count);
        Assert.Equal("mine", nodes.LastWrite?.OpaqueId);
    }

    [Fact]
    public void Client_InTwoRepositories_IsShared()
    {
        // Each client checks once that it talks to Elasticsearch, and stops working if that response is missing a header.
        using var nodes = new FakeNodes(_ => new Answer(200, Saved));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var first = new FakeNodesRepository(configuration);
        using var second = new FakeNodesRepository(configuration);

        Assert.Same(first.Client, second.Client);
    }

    [Fact]
    public async Task AddAsync_WhenSingleNodeSendsInvalidResponse_SendsWriteOnce()
    {
        var invalidResponse = new HttpRequestException(HttpRequestError.InvalidResponse, "Received an invalid status line: 'x'.");
        using var nodes = new FakeNodes(_ => new Answer(Error: invalidResponse));
        using var configuration = new FakeNodesConfiguration(nodes, new SingleNodePool(new Uri("http://node-1:9200")));
        using var repository = new FakeNodesRepository(configuration);

        var exception = await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, "Add"));

        Assert.Same(invalidResponse, exception.InnerException);
        Assert.Single(nodes.Writes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AddAsync_WhenNodeIsDown_ReachesHealthyNode(bool ping)
    {
        using var nodes = new FakeNodes(_ => new Answer(200, Saved)) { DownNode = "node-1" };
        using var configuration = new FakeNodesConfiguration(nodes, configure: s => s.DisablePing(!ping));
        using var repository = new FakeNodesRepository(configuration);

        await WriteAsync(repository, "Add");

        Assert.Equal(ping ? ["node-2"] : ["node-1", "node-2"], nodes.Writes);
        Assert.Equal("node-1", Assert.Single(configuration.Nodes, n => !n.IsAlive).Uri.Host);
    }

    [Fact]
    public async Task AddAsync_WhenGatewayFailsAfterNodeWasDown_ReportsTheGatewayFailure()
    {
        using var nodes = new FakeNodes(_ => new Answer(502, "{}")) { DownNode = "node-1" };
        using var configuration = new FakeNodesConfiguration(nodes, configure: s => s.DisablePing());
        using var repository = new FakeNodesRepository(configuration);

        var exception = await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, "Add"));

        Assert.Contains("502", exception.Message);
        Assert.Equal(["node-1", "node-2"], nodes.Writes);
    }

    [Fact]
    public async Task PatchAsync_WhenNodeIsDownAndDocumentChanged_PatchesAgain()
    {
        // The patch never reached the first node, so the conflict is with another write.
        int writes = 0;
        using var nodes = new FakeNodes(_ => ++writes is 1
            ? new Answer(200, """{"errors":true,"items":[{"index":{"_index":"identity","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception","reason":"changed"}}}]}""")
            : new Answer(200, """{"errors":false,"items":[{"index":{"_index":"identity","_id":"1","status":200,"result":"updated","_seq_no":2,"_primary_term":1}}]}"""))
        { DownNode = "node-2" };
        using var configuration = new FakeNodesConfiguration(nodes, configure: s => s.DisablePing());
        using var repository = new FakeNodesRepository(configuration);

        await WriteAsync(repository, "ActionPatch");

        Assert.Equal("node-2", nodes.Writes[0]);
        Assert.Equal(3, nodes.Writes.Count);
    }

    [Fact]
    public async Task GetByIdAsync_WhenGatewayFails_ReadsFromNextNode()
    {
        int reads = 0;
        using var nodes = new FakeNodes(_ => ++reads is 1 ? new Answer(502, "{}") : new Answer(200, Stored));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration);

        var document = await repository.GetByIdAsync("1");

        Assert.Equal("1", document?.Id);
        Assert.Equal(["node-1", "node-2"], nodes.Reads);
    }

    [Fact]
    public async Task FindAsync_WhenGatewayFails_SearchesOnNextNode()
    {
        // A search is a POST like most writes, and must not be mistaken for one.
        int searches = 0;
        using var nodes = new FakeNodes(_ => ++searches is 1 ? new Answer(502, "{}") : new Answer(200, Found));
        using var configuration = new FakeNodesConfiguration(nodes);
        using var repository = new FakeNodesRepository(configuration);

        var results = await repository.FindAsync(q => q);

        Assert.Equal("1", Assert.Single(results.Documents).Id);
        Assert.Equal(2, nodes.Reads.Distinct().Count());
    }

    [Fact]
    public async Task AddAsync_WhenGatewayFailsWithSniffing_FindsNewNodesWithoutSendingAgain()
    {
        using var nodes = new FakeNodes(request => request.Uri.Host is "node-9" ? new Answer(200, Saved) : new Answer(502, "{}"));
        using var pool = new SniffingNodePool([new Uri("http://node-1:9200"), new Uri("http://node-2:9200")], randomize: false);
        using var configuration = new FakeNodesConfiguration(nodes, pool, s => s.SniffOnStartup(false));
        using var repository = new FakeNodesRepository(configuration);

        await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, "Add"));
        Assert.Equal(["node-1"], nodes.Writes);
        Assert.Equal(1, nodes.Sniffs);

        await WriteAsync(repository, "Add");
        Assert.Equal(["node-1", "node-9"], nodes.Writes);
    }

    [Fact]
    public async Task AddAsync_WithNodePredicate_SkipsExcludedNodes()
    {
        using var nodes = new FakeNodes(_ => new Answer(200, Saved));
        using var configuration = new FakeNodesConfiguration(nodes, configure: s => s.NodePredicate(n => n.Uri.Host is "node-3"));
        using var repository = new FakeNodesRepository(configuration);

        await WriteAsync(repository, "Add");
        await WriteAsync(repository, "Add");

        Assert.Equal(["node-3", "node-3"], nodes.Writes);
    }

    [Fact]
    public async Task AddAsync_WithCustomTransport_SendsWriteOnceThroughIt()
    {
        using var nodes = new FakeNodes(_ => new Answer(502, "{}"));
        var transport = DispatchProxy.Create<ITransport<IElasticsearchClientSettings>, CountingTransport>();
        var counter = (CountingTransport)transport;
        using var configuration = new FakeNodesConfiguration(nodes)
        {
            CreateClient = settings =>
            {
                counter.Inner = new DistributedTransport<IElasticsearchClientSettings>(settings);
                return new ElasticsearchClient(transport);
            }
        };
        using var repository = new FakeNodesRepository(configuration);

        await Assert.ThrowsAsync<DocumentException>(() => WriteAsync(repository, "Add"));

        Assert.Equal(1, counter.Requests);
        Assert.Single(nodes.Writes);
    }

    [Fact]
    public async Task RemoveAsync_WithClientSubclass_CallsItsOverridesAndWarns()
    {
        using var nodes = new FakeNodes(_ => new Answer(200, Saved));
        CountingClient? client = null;
        var log = new TestLogger();
        using var configuration = new FakeNodesConfiguration(nodes, log: log) { CreateClient = settings => client = new CountingClient(settings) };
        using var repository = new FakeNodesRepository(configuration);

        await WriteAsync(repository, "Remove");

        Assert.Equal(1, client?.Deletes);
        Assert.Single(log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains(nameof(CountingClient)));
    }

    [Fact]
    public async Task AddAsync_KeepsTheClientSettings()
    {
        using var nodes = new FakeNodes(_ => new Answer(200, Saved));
        using var configuration = new FakeNodesConfiguration(nodes, configure: s => s
            .Authentication(new BasicAuthentication("user", "password"))
            .RequestTimeout(TimeSpan.FromSeconds(37))
            .ResponseBuilder(DispatchProxy.Create<IResponseBuilder, Broken>()));
        using var repository = new FakeNodesRepository(configuration);

        await WriteAsync(repository, "Add");

        // Compares every setting, so that one added by a newer client isn't lost unnoticed.
        ITransportConfiguration expected = configuration.Client.ElasticsearchClientSettings;
        string[] replaced = [nameof(expected.RequestInvoker), nameof(expected.NodePredicate), nameof(expected.UrlFormatter)];
        foreach (var property in typeof(ITransportConfiguration).GetProperties().Concat(typeof(IRequestConfiguration).GetProperties()).Where(p => !replaced.Contains(p.Name)))
            Assert.True(Equals(property.GetValue(expected), property.GetValue(nodes.LastWrite?.ConnectionSettings)), property.Name);
    }

    private static Task WriteAsync(FakeNodesRepository repository, string operation)
    {
        var document = new Identity { Id = "1" };
        Identity[] documents = [document, new Identity { Id = "2" }];
        var script = new ScriptPatch("ctx._source.count++");
        return operation switch
        {
            "Add" => repository.AddAsync(document),
            "Save" => repository.SaveAsync(document),
            "Remove" => repository.RemoveAsync(document),
            "ScriptPatch" => repository.PatchAsync("1", script),
            "PartialPatch" => repository.PatchAsync("1", new PartialPatch(new { count = 1 })),
            "ActionPatch" => repository.PatchAsync("1", new ActionPatch<Identity>(_ => true)),
            "BulkAdd" => repository.AddAsync(documents),
            "BulkSave" => repository.SaveAsync(documents),
            "BulkRemove" => repository.RemoveAsync(documents),
            "BulkScriptPatch" => repository.PatchAsync(new[] { "1", "2" }, script),
            "PatchAll" => repository.PatchAllAsync(q => q, script),
            "RemoveAll" => repository.RemoveAllAsync(),
            _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, null)
        };
    }

    private sealed class FakeNodesRepository : ElasticRepositoryBase<Identity>
    {
        public FakeNodesRepository(FakeNodesConfiguration configuration, string? pipeline = null) : base(new FakeNodesIndex(configuration))
        {
            DefaultPipeline = pipeline;
            DisableCache();
            NotificationsEnabled = false;
        }

        public ElasticsearchClient Client => _client;
    }

    private sealed class FakeNodesIndex(IElasticConfiguration configuration) : Index<Identity>(configuration, "identity")
    {
        public override Task EnsureIndexAsync(object? target) => Task.CompletedTask;
    }

    private sealed class FakeNodesConfiguration(FakeNodes nodes, NodePool? pool = null, Action<ElasticsearchClientSettings>? configure = null, ILoggerFactory? log = null)
        : ElasticConfiguration(loggerFactory: log)
    {
        private readonly NodePool _pool = pool ?? new StaticNodePool([new Uri("http://node-1:9200"), new Uri("http://node-2:9200"), new Uri("http://node-3:9200")], randomize: false);

        public IReadOnlyCollection<Node> Nodes => _pool.Nodes;
        public Func<IElasticsearchClientSettings, ElasticsearchClient> CreateClient { get; init; } = settings => new ElasticsearchClient(settings);

        protected override ElasticsearchClient CreateElasticClient()
        {
            var settings = new ElasticsearchClientSettings(_pool, nodes);
            configure?.Invoke(settings);
            return CreateClient(settings);
        }
    }

    /// <summary>Says no to every question and throws on every other call.</summary>
    private class Broken : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return targetMethod?.ReturnType == typeof(bool) ? false : throw new InvalidOperationException("Broken");
        }
    }

    private class CountingTransport : DispatchProxy
    {
        public ITransport<IElasticsearchClientSettings>? Inner { get; set; }
        public int Requests { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name is nameof(ITransport.RequestAsync))
                Requests++;

            return targetMethod.Invoke(Inner, args);
        }
    }

    private sealed class CountingClient(IElasticsearchClientSettings settings) : ElasticsearchClient(settings)
    {
        public int Deletes { get; private set; }

        public override Task<DeleteResponse> DeleteAsync(DeleteRequest request, CancellationToken cancellationToken = default)
        {
            Deletes++;
            return base.DeleteAsync(request, cancellationToken);
        }
    }

    private sealed record Answer(int? Status = null, string Body = "", Exception? Error = null);

    /// <summary>
    /// Records document requests and gets their answers from <paramref name="answer"/>. Pings succeed, and a sniff always
    /// finds a single node, "node-9".
    /// </summary>
    private sealed class FakeNodes(Func<Endpoint, Answer> answer) : IRequestInvoker
    {
        private static readonly Dictionary<string, IEnumerable<string>> _headers = new() { ["x-elastic-product"] = ["Elasticsearch"] };
        private readonly InMemoryRequestInvoker _invoker = new();

        /// <summary>The host that refuses connections, if any.</summary>
        public string? DownNode { get; init; }

        /// <summary>The host of every write, in order.</summary>
        public List<string> Writes { get; } = [];

        /// <summary>The host of every GET and search, in order.</summary>
        public List<string> Reads { get; } = [];

        public int Sniffs { get; private set; }

        public BoundConfiguration? LastWrite { get; private set; }

        public ResponseFactory ResponseFactory => _invoker.ResponseFactory;

        public TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData)
            where TResponse : TransportResponse, new()
        {
            var (status, body, error) = Respond(endpoint, boundConfiguration);
            byte[] bytes = Encoding.UTF8.GetBytes(body);
            return ResponseFactory.Create<TResponse>(endpoint, boundConfiguration, postData, error, status, _headers, new MemoryStream(bytes), "application/json", bytes.Length, null, null);
        }

        public Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData, CancellationToken cancellationToken = default)
            where TResponse : TransportResponse, new()
            => Task.FromResult(Request<TResponse>(endpoint, boundConfiguration, postData));

        private Answer Respond(Endpoint endpoint, BoundConfiguration boundConfiguration)
        {
            if (endpoint.PathAndQuery.StartsWith("_nodes", StringComparison.Ordinal))
            {
                Sniffs++;
                return new Answer(200, """{"cluster_name":"fake","nodes":{"9":{"name":"node-9","roles":["master","data"],"http":{"publish_address":"node-9:9200"}}}}""");
            }

            // Requests that the repository needs before the one under test.
            if (endpoint.PathAndQuery.Contains("_mapping", StringComparison.Ordinal))
                return new Answer(200, "{}");
            if (endpoint.PathAndQuery.Contains("_pit", StringComparison.Ordinal))
                return new Answer(200, """{"id":"1"}""");
            if (endpoint.PathAndQuery.Contains("_mget", StringComparison.Ordinal))
                return new Answer(200, $$"""{"docs":[{{Stored}}]}""");

            bool isDown = endpoint.Uri.Host == DownNode;
            if (endpoint.Method is HttpMethod.HEAD)
                return isDown ? new Answer(Error: _connectionRefused) : new Answer(200);

            bool isRead = endpoint.Method is HttpMethod.GET || endpoint.PathAndQuery.Contains("_search", StringComparison.Ordinal);
            (isRead ? Reads : Writes).Add(endpoint.Uri.Host);
            if (!isRead)
                LastWrite = boundConfiguration;

            return isDown ? new Answer(Error: _connectionRefused) : answer(endpoint);
        }

        public void Dispose() => ((IDisposable)_invoker).Dispose();
    }
}
