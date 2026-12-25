using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Resilience;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Answers the requests of a successful reindex of 10 documents that don't change meanwhile, unless a response is replaced.
/// </summary>
internal sealed class StubElasticsearch : IRequestInvoker
{
    public static readonly ReindexWorkItem WorkItem = new() { OldIndex = "old", NewIndex = "new", Alias = "alias", TimestampField = "updatedUtc", DeleteOld = true };

    /// <summary>The task details that the client requires in every task status.</summary>
    public const string Task = """{ "node": "node", "id": 1, "type": "transport", "action": "indices:data/write/reindex", "start_time_in_millis": 1, "running_time_in_nanos": 1, "cancellable": true, "headers": {} }""";

    /// <summary>The body of the response when Elasticsearch refuses a request because it is too busy.</summary>
    public const string Rejection = """{ "error": { "type": "es_rejected_execution_exception", "reason": "rejected execution" }, "status": 429 }""";

    private readonly InMemoryRequestInvoker _responseFactory = new();
    private readonly ImmediateTimeProvider _timeProvider = new();
    private readonly Dictionary<string, (int StatusCode, string Body)> _responses = new()
    {
        ["GET /_alias/alias"] = (200, """{ "old": { "aliases": { "alias": {} } } }"""),
        ["GET /old/_alias"] = (200, """{ "old": { "aliases": { "alias": {} } } }"""),
        ["HEAD /new"] = (200, ""),
        ["GET /new/_settings"] = (200, """{ "new": { "settings": { "index": { "uuid": "a" } } } }"""),
        ["GET /old/_settings"] = (200, """{ "old": { "settings": { "index": { "number_of_shards": "1" } } } }"""),
        ["GET /old/_stats"] = (200, CreateStats(9)),
        ["GET /_tasks"] = (200, """{ "nodes": {} }"""),
        ["POST /old/_refresh"] = (200, """{ "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["GET /new/_alias"] = (200, """{ "new": { "aliases": {} } }"""),
        ["POST /new/_refresh"] = (200, """{ "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["POST /old/_search"] = (200, CreateChange(10)),
        ["POST /_reindex"] = (200, """{ "task": "node:1" }"""),
        ["GET /_tasks/node:1"] = (200, $$"""{ "completed": true, "task": {{Task}}, "response": { "total": 10, "updated": 10, "failures": [] } }"""),
        ["POST /_tasks/node:1/_cancel"] = (200, """{ "nodes": {} }"""),
        ["PUT /old/_block/write"] = (200, """{ "acknowledged": true, "shards_acknowledged": true, "indices": [{ "name": "old", "blocked": true }] }"""),
        ["PUT /old/_settings"] = (200, """{ "acknowledged": true }"""),
        ["POST /_aliases"] = (200, """{ "acknowledged": true }"""),
        ["POST /old/_count"] = (200, """{ "count": 10, "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["POST /new/_count"] = (200, """{ "count": 10, "_shards": { "total": 1, "successful": 1, "failed": 0 } }"""),
        ["DELETE /old"] = (200, """{ "acknowledged": true }"""),
        ["HEAD /new-error"] = (404, ""),
        ["PUT /new-error"] = (200, """{ "acknowledged": true, "shards_acknowledged": true, "index": "new-error" }"""),
        ["POST /new-error/_doc"] = (201, """{ "_index": "new-error", "_id": "a", "_version": 1, "result": "created", "_shards": { "total": 1, "successful": 1, "failed": 0 }, "_seq_no": 0, "_primary_term": 1 }""")
    };

    public (int StatusCode, string Body) this[string request] { get => _responses[request]; set => _responses[request] = value; }
    public Action<string>? OnRequest { get; set; }

    /// <summary>The error of the next request to start a reindex, which then isn't answered.</summary>
    public Exception? ReindexError { get; set; }
    public List<string> Requests { get; } = [];

    /// <summary>How long the reindexer waited each time. The waits end immediately.</summary>
    public List<TimeSpan> Delays => _timeProvider.Delays;

    /// <summary>The query strings of the requests that start a reindex.</summary>
    public List<string> ReindexQueries { get; } = [];

    /// <summary>The body of the last request to update the aliases.</summary>
    public string? AliasUpdate { get; private set; }

    public ResponseFactory ResponseFactory => _responseFactory.ResponseFactory;

    /// <summary>The statistics of the old index after a write with this sequence number.</summary>
    /// <param name="sequenceNumber">The sequence number of the last write.</param>
    /// <param name="globalCheckpoint">The last write that has reached the replicas, by default all of them.</param>
    public static string CreateStats(long sequenceNumber, long? globalCheckpoint = null) =>
        $$"""{ "_shards": { "total": 1, "successful": 1, "failed": 0 }, "_all": {}, "indices": { "old": { "health": "green", "shards": { "0": [{ "routing": { "primary": true, "node": "a", "state": "STARTED" }, "seq_no": { "max_seq_no": {{sequenceNumber}}, "local_checkpoint": {{sequenceNumber}}, "global_checkpoint": {{globalCheckpoint ?? sequenceNumber}} } }] } } } }""";

    /// <summary>The search result for a document that was written with this sequence number.</summary>
    public static string CreateChange(long sequenceNumber) =>
        $$"""{ "took": 1, "timed_out": false, "_shards": { "total": 1, "successful": 1, "failed": 0 }, "hits": { "hits": [{ "_index": "old", "_id": "{{sequenceNumber}}", "_seq_no": {{sequenceNumber}}, "_primary_term": 1, "_source": { "name": "confidential" } }] } }""";

    public ElasticReindexer CreateReindexer(ILogger? logger = null, int maxAttempts = 2)
    {
        // Two nodes, because the client only repeats requests on another node. Buffered requests show up in the log if they are logged.
        var nodes = new StaticNodePool([new Uri("http://localhost:9200"), new Uri("http://localhost:9201")]);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(nodes, this).DisablePing().DisableDirectStreaming());
        var resiliencePolicyProvider = new ResiliencePolicyProvider().WithPolicy<ElasticReindexer>(p => p.WithMaxAttempts(maxAttempts).WithDelay(TimeSpan.Zero));
        return new ElasticReindexer(client, new Foundatio.Serializer.SystemTextJsonSerializer(), _timeProvider, resiliencePolicyProvider, logger);
    }

    public Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData, CancellationToken cancellationToken = default) where TResponse : TransportResponse, new()
    {
        string request = $"{endpoint.Method} {Uri.UnescapeDataString(endpoint.Uri.AbsolutePath)}";
        Requests.Add(request);
        var (statusCode, body) = _responses[request];
        if (request is "PUT /old/_block/write" && statusCode is 200)
            _responses["GET /old/_settings"] = (200, """{ "old": { "settings": { "index": { "number_of_shards": "1", "blocks": { "write": "true" } } } } }""");

        OnRequest?.Invoke(request);

        if (request is "POST /_aliases")
        {
            using var stream = new MemoryStream();
            postData!.Write(stream, boundConfiguration.ConnectionSettings, disableDirectStreaming: false);
            AliasUpdate = Encoding.UTF8.GetString(stream.ToArray());
        }

        if (request is "POST /_reindex")
            ReindexQueries.Add(endpoint.Uri.Query);

        Exception? error = null;
        if (request is "POST /_reindex" && ReindexError is not null)
        {
            (error, statusCode, body) = (ReindexError, 0, "");
            ReindexError = null;
        }

        var invoker = new InMemoryRequestInvoker(Encoding.UTF8.GetBytes(body), statusCode, error, contentType: "application/json",
            headers: new Dictionary<string, IEnumerable<string>> { ["x-elastic-product"] = ["Elasticsearch"] });
        return invoker.RequestAsync<TResponse>(endpoint, boundConfiguration, postData, cancellationToken);
    }

    public TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData) where TResponse : TransportResponse, new() => throw new NotSupportedException();

    public void Dispose() { }
}

/// <summary>
/// Doesn't wait for delays.
/// </summary>
internal sealed class ImmediateTimeProvider : TimeProvider
{
    public List<TimeSpan> Delays { get; } = [];

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        if (dueTime <= TimeSpan.Zero)
            return base.CreateTimer(callback, state, dueTime, period);

        Delays.Add(dueTime);
        return base.CreateTimer(callback, state, TimeSpan.Zero, period);
    }
}
