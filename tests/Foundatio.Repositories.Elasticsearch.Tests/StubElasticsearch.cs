using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Resilience;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Answers the requests of a successful reindex of 10 documents, unless a response is replaced.
/// </summary>
internal sealed class StubElasticsearch : IRequestInvoker
{
    public static readonly ReindexWorkItem WorkItem = new() { OldIndex = "old", NewIndex = "new", Alias = "alias", TimestampField = "updatedUtc", DeleteOld = true };

    /// <summary>The task details that the client requires in every task status.</summary>
    public const string Task = """{ "node": "node", "id": 1, "type": "transport", "action": "indices:data/write/reindex", "start_time_in_millis": 1, "running_time_in_nanos": 1, "cancellable": true, "headers": {} }""";

    private readonly InMemoryRequestInvoker _responseFactory = new();
    private readonly Dictionary<string, (int StatusCode, string Body)> _responses = new()
    {
        ["GET /_alias/alias"] = (200, """{ "old": { "aliases": { "alias": {} } } }"""),
        ["GET /old/_alias"] = (200, """{ "old": { "aliases": { "alias": {} } } }"""),
        ["GET /old/_stats"] = (200, """{ "_shards": {}, "_all": {}, "indices": { "old": { "shards": { "0": [{ "routing": { "primary": true, "node": "a", "state": "STARTED" }, "seq_no": { "max_seq_no": 9, "local_checkpoint": 9, "global_checkpoint": 9 } }] } } } }"""),
        ["GET /_tasks"] = (200, """{ "nodes": {} }"""),
        ["POST /old/_refresh"] = (200, """{ "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["GET /new/_alias"] = (200, """{ "new": { "aliases": {} } }"""),
        ["POST /new/_refresh"] = (200, """{ "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["POST /_reindex"] = (200, """{ "task": "node:1" }"""),
        ["GET /_tasks/node:1"] = (200, $$"""{ "completed": true, "task": {{Task}}, "response": { "total": 10, "updated": 10, "failures": [] } }"""),
        ["POST /_tasks/node:1/_cancel"] = (200, """{ "nodes": {} }"""),
        ["POST /_aliases"] = (200, """{ "acknowledged": true }"""),
        ["POST /old/_count"] = (200, """{ "count": 10, "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["POST /new/_count"] = (200, """{ "count": 10, "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["DELETE /old"] = (200, """{ "acknowledged": true }""")
    };

    public (int StatusCode, string Body) this[string request] { get => _responses[request]; set => _responses[request] = value; }
    public Action<string>? OnRequest { get; set; }
    public List<string> Requests { get; } = [];
    public ResponseFactory ResponseFactory => _responseFactory.ResponseFactory;

    public ElasticReindexer CreateReindexer()
    {
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), this));
        var resiliencePolicyProvider = new ResiliencePolicyProvider().WithPolicy<ElasticReindexer>(p => p.WithMaxAttempts(2).WithDelay(TimeSpan.Zero));
        return new ElasticReindexer(client, new Foundatio.Serializer.SystemTextJsonSerializer(), TimeProvider.System, resiliencePolicyProvider);
    }

    public Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData, CancellationToken cancellationToken = default) where TResponse : TransportResponse, new()
    {
        string request = $"{endpoint.Method} {Uri.UnescapeDataString(endpoint.Uri.AbsolutePath)}";
        Requests.Add(request);
        var (statusCode, body) = _responses[request];
        OnRequest?.Invoke(request);

        var invoker = new InMemoryRequestInvoker(Encoding.UTF8.GetBytes(body), statusCode, exception: null, contentType: "application/json",
            headers: new Dictionary<string, IEnumerable<string>> { ["x-elastic-product"] = ["Elasticsearch"] });
        return invoker.RequestAsync<TResponse>(endpoint, boundConfiguration, postData, cancellationToken);
    }

    public TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData) where TResponse : TransportResponse, new() => throw new NotSupportedException();

    public void Dispose() { }
}
