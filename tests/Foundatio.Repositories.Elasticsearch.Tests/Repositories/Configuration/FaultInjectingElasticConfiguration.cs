using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Serialization;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Messaging;
using Foundatio.Queues;
using Foundatio.Repositories.Serialization;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;

/// <summary>Lets a test answer chosen requests itself, for example to act as an overloaded cluster.</summary>
public sealed class FaultInjectingElasticConfiguration(IQueue<WorkItemData> workItemQueue, ICacheClient cacheClient, IMessageBus messageBus, ILoggerFactory loggerFactory)
    : MyAppElasticConfiguration(workItemQueue, cacheClient, messageBus, loggerFactory)
{
    public FaultInjectingRequestInvoker Invoker { get; } = new();

    /// <summary>Gives the client a second address of the test cluster, so it sends a request that fails on one node to the other.</summary>
    public bool HasTwoNodes { get; init; }

    protected override NodePool CreateConnectionPool()
    {
        var pool = base.CreateConnectionPool();
        if (!HasTwoNodes)
            return pool;

        var uri = pool.Nodes.First().Uri;
        string host = uri.HostNameType is UriHostNameType.Dns ? Dns.GetHostAddresses(uri.Host, AddressFamily.InterNetwork)[0].ToString() : "localhost";
        return new StaticNodePool([uri, new UriBuilder(uri) { Host = host }.Uri]);
    }

    protected override ElasticsearchClient CreateElasticClient()
    {
        var settings = new ElasticsearchClientSettings(CreateConnectionPool(), Invoker,
            (_, clientSettings) => new DefaultSourceSerializer(clientSettings, options => options.ConfigureFoundatioRepositoryDefaults()));
        ConfigureSettings(settings);
        foreach (var index in Indexes)
            index.ConfigureSettings(settings);

        return new ElasticsearchClient(settings);
    }
}

/// <summary>Sends requests to the test cluster, except the ones a test queued a response for.</summary>
public sealed class FaultInjectingRequestInvoker : IRequestInvoker
{
    private static readonly Dictionary<string, IEnumerable<string>> _headers = new() { ["x-elastic-product"] = ["Elasticsearch"] };
    private readonly HttpRequestInvoker _inner = new();
    private readonly ConcurrentQueue<(HttpMethod Method, string Path, int StatusCode, string Body)> _responses = new();
    private readonly ConcurrentQueue<(HttpMethod Method, string Path)> _droppedResponses = new();
    private readonly ConcurrentQueue<(HttpMethod Method, string Path, int? StatusCode)> _lostResponses = new();
    private readonly ConcurrentQueue<(HttpMethod Method, string Path)> _requests = new();

    public ResponseFactory ResponseFactory => _inner.ResponseFactory;

    /// <summary>Answers the next requests with this method whose path contains <paramref name="path"/>, instead of sending them.</summary>
    public void Respond(HttpMethod method, string path, int statusCode, string body, int count = 1)
    {
        for (int i = 0; i < count; i++)
            _responses.Enqueue((method, path, statusCode, body));
    }

    /// <summary>Sends the next request with this method whose path contains <paramref name="path"/>, but drops the connection in the middle of the answer.</summary>
    public void DropResponse(HttpMethod method, string path) => _droppedResponses.Enqueue((method, path));

    /// <summary>
    /// Sends the next request with this method whose path contains <paramref name="path"/>, but replaces its response with the error
    /// of a gateway, or with a lost connection when there is no <paramref name="statusCode"/>.
    /// </summary>
    public void LoseResponse(HttpMethod method, string path, int? statusCode) => _lostResponses.Enqueue((method, path, statusCode));

    /// <summary>Answers the next check of an update or delete by query task.</summary>
    public void RespondWithTask(bool isCompleted, int count = 1, int total = 0, int updated = 0, int deleted = 0, int conflicts = 0, bool isCanceled = false)
    {
        Respond(HttpMethod.GET, "/_tasks/", 200, $$"""
            {"completed":{{(isCompleted ? "true" : "false")}},"task":{"node":"n","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{},
              "status":{"total":{{total}},"updated":{{updated}},"created":0,"deleted":{{deleted}},"batches":1,"version_conflicts":{{conflicts}},"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0} },
              "response":{ {{(isCanceled ? "\"canceled\":\"by user request\"," : "")}}"failures":[] } }
            """, count);
    }

    public int CountRequests(HttpMethod method, string path) => _requests.Count(r => r.Method == method && r.Path.Contains(path, StringComparison.Ordinal));

    public TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData)
        where TResponse : TransportResponse, new()
        => GetInvoker(endpoint).Request<TResponse>(endpoint, boundConfiguration, postData);

    public async Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData, CancellationToken cancellationToken = default)
        where TResponse : TransportResponse, new()
    {
        var response = await GetInvoker(endpoint).RequestAsync<TResponse>(endpoint, boundConfiguration, postData, cancellationToken);
        if (_droppedResponses.TryPeek(out var dropped) && endpoint.Method == dropped.Method && endpoint.Uri.AbsolutePath.Contains(dropped.Path, StringComparison.Ordinal) && _droppedResponses.TryDequeue(out _))
            throw new IOException("The response ended prematurely.");

        if (!_lostResponses.TryPeek(out var lost) || endpoint.Method != lost.Method || !endpoint.Uri.AbsolutePath.Contains(lost.Path, StringComparison.Ordinal) || !_lostResponses.TryDequeue(out lost))
            return response;

        var exception = lost.StatusCode is null ? new IOException("The connection was closed") : null;
        return await ResponseFactory.CreateAsync<TResponse>(endpoint, boundConfiguration, postData, exception, lost.StatusCode, _headers, Stream.Null, "application/json", 0, null, null, cancellationToken);
    }

    private IRequestInvoker GetInvoker(Endpoint endpoint)
    {
        string path = endpoint.Uri.AbsolutePath;
        _requests.Enqueue((endpoint.Method, path));
        if (!_responses.TryPeek(out var response) || endpoint.Method != response.Method || !path.Contains(response.Path, StringComparison.Ordinal) || !_responses.TryDequeue(out response))
            return _inner;

        return new InMemoryRequestInvoker(Encoding.UTF8.GetBytes(response.Body), response.StatusCode, exception: null, contentType: "application/json", headers: _headers);
    }

    public void Dispose() => ((IDisposable)_inner).Dispose();
}
