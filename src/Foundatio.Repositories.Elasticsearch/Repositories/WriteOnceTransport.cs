using System;
using System.Diagnostics;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Extensions;
using Microsoft.Extensions.Logging;
using HttpMethod = Elastic.Transport.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch;

/// <summary>
/// Stops the client from sending a document write again once a server may have applied it. After a 502, 503, 504 or a lost
/// response the client moves on to the next node. That is fine for reads, but it runs a script twice and reports a
/// successful save as a version conflict.
/// </summary>
/// <remarks>
/// No client setting replaces this. Elastic.Transport 1.1.0 ignores MaxRetries here. Version 2.0.1 respects MaxRetries = 0,
/// but then a write fails when its node is down, instead of reaching a healthy one.
/// Node selection, pings, sniffing and node health stay with the wrapped transport. A write still moves on to the next node
/// when it could not connect.
/// </remarks>
internal sealed partial class WriteOnceTransport(ITransport<IElasticsearchClientSettings> transport) : ITransport<IElasticsearchClientSettings>
{
    private static readonly ConditionalWeakTable<ElasticsearchClient, ElasticsearchClient> _clients = new();

    /// <summary>
    /// Returns a client that uses this transport, always the same one for the same client. A subclass is returned as it is,
    /// because its overrides would be lost.
    /// </summary>
    public static ElasticsearchClient Wrap(ElasticsearchClient client, ILogger logger)
    {
        if (client.GetType() == typeof(ElasticsearchClient))
            return _clients.GetValue(client, c => new ElasticsearchClient(new WriteOnceTransport(c.Transport)));

        logger.LogWarning("{ClientType} is a subclass of ElasticsearchClient, so it can send a write again that Elasticsearch already applied", client.GetType().Name);
        return client;
    }

    public IElasticsearchClientSettings Configuration => transport.Configuration;
    ITransportConfiguration ITransport.Configuration => Configuration;

    public TResponse Request<TResponse>(in EndpointPath path, PostData? postData, Action<Activity>? configureActivity, IRequestConfiguration? localConfiguration)
        where TResponse : TransportResponse, new()
    {
        return transport.Request<TResponse>(path, postData, configureActivity, ConfigureRequest(path, localConfiguration));
    }

    public Task<TResponse> RequestAsync<TResponse>(in EndpointPath path, PostData? postData, Action<Activity>? configureActivity, IRequestConfiguration? localConfiguration, CancellationToken cancellationToken = default)
        where TResponse : TransportResponse, new()
    {
        return transport.RequestAsync<TResponse>(path, postData, configureActivity, ConfigureRequest(path, localConfiguration), cancellationToken);
    }

    private IRequestConfiguration? ConfigureRequest(in EndpointPath path, IRequestConfiguration? localConfiguration)
    {
        // A repeated delete finds nothing to delete, and the repository accepts that.
        bool isWrite = path.Method is not (HttpMethod.GET or HttpMethod.HEAD or HttpMethod.DELETE) && DocumentWriteRegex().IsMatch(path.PathAndQuery);
        if (!isWrite)
            return localConfiguration;

        var original = localConfiguration as BoundConfiguration ?? new BoundConfiguration(Configuration, localConfiguration);
        return new BoundConfiguration(new WriteConfiguration(original), localConfiguration);
    }

    [GeneratedRegex("^/?([^/?]+/)?_(bulk|create|delete_by_query|doc|update|update_by_query)([/?]|$)")]
    private static partial Regex DocumentWriteRegex();

    /// <summary>The client's own settings for one write, except that no node is eligible once the write may have been applied.</summary>
    private sealed record WriteConfiguration : TransportConfiguration, ITransportConfiguration
    {
        private readonly WriteOnceInvoker _invoker;

        public WriteConfiguration(BoundConfiguration original) : base(original.ConnectionSettings)
        {
            var settings = original.ConnectionSettings;
            _invoker = new WriteOnceInvoker(settings.RequestInvoker, original);
            var isEligible = settings.NodePredicate ?? settings.ProductRegistration.NodePredicate;
            NodePredicate = node => !_invoker.MayHaveBeenApplied && isEligible(node);

            // The base constructor doesn't copy them.
            ResponseBuilders = settings.ResponseBuilders;
        }

        IRequestInvoker ITransportConfiguration.RequestInvoker => _invoker;
    }

    /// <summary>
    /// Sends every request with the <paramref name="original"/> configuration. Elastic.Transport 2.x keeps separate connections
    /// for every settings object, so with a <see cref="WriteConfiguration"/> each write would open its own.
    /// </summary>
    private sealed class WriteOnceInvoker(IRequestInvoker invoker, BoundConfiguration original) : IRequestInvoker
    {
        public bool MayHaveBeenApplied { get; private set; }

        public ResponseFactory ResponseFactory => invoker.ResponseFactory;

        public TResponse Request<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData)
            where TResponse : TransportResponse, new()
        {
            if (IsPingOrSniff(endpoint))
                return invoker.Request<TResponse>(endpoint, original, postData);

            BeforeWrite();
            var response = invoker.Request<TResponse>(endpoint, original, postData);
            AfterWrite(response);
            return response;
        }

        public async Task<TResponse> RequestAsync<TResponse>(Endpoint endpoint, BoundConfiguration boundConfiguration, PostData? postData, CancellationToken cancellationToken)
            where TResponse : TransportResponse, new()
        {
            if (IsPingOrSniff(endpoint))
                return await invoker.RequestAsync<TResponse>(endpoint, original, postData, cancellationToken).AnyContext();

            BeforeWrite();
            var response = await invoker.RequestAsync<TResponse>(endpoint, original, postData, cancellationToken).AnyContext();
            AfterWrite(response);
            return response;
        }

        private static bool IsPingOrSniff(Endpoint endpoint) => endpoint.Method is HttpMethod.GET or HttpMethod.HEAD;

        private void BeforeWrite()
        {
            // With a single node the client doesn't ask for the next one. After an invalid status line it sends again to the
            // same node, but that error also occurs when stray bytes precede the answer to a write that was applied.
            if (MayHaveBeenApplied)
                throw new PipelineException(PipelineFailure.BadResponse);

            MayHaveBeenApplied = true;
        }

        private void AfterWrite(TransportResponse response)
        {
            bool couldNotConnect = response.ApiCallDetails is { HttpStatusCode: null, OriginalException: HttpRequestException exception }
                && exception.HttpRequestError is HttpRequestError.ConnectionError or HttpRequestError.NameResolutionError
                    or HttpRequestError.ProxyTunnelError or HttpRequestError.SecureConnectionError;
            MayHaveBeenApplied = !couldNotConnect;
        }

        // The invoker belongs to the client's settings.
        public void Dispose() { }
    }
}
