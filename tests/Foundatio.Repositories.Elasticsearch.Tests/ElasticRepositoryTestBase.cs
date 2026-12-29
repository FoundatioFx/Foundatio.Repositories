using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Messaging;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Queues;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Serializer;
using Foundatio.Utility;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public abstract class ElasticRepositoryTestBase : TestWithLoggingBase
{
    protected readonly MyAppElasticConfiguration _configuration;
    protected readonly InMemoryCacheClient _cache;
    protected readonly ElasticsearchClient _client;
    protected readonly IQueue<WorkItemData> _workItemQueue;
    protected readonly InMemoryMessageBus _messageBus;
    protected readonly ITextSerializer _serializer;

    public ElasticRepositoryTestBase(ITestOutputHelper output) : base(output)
    {
        Log.SetLogLevel<ScheduledTimer>(LogLevel.Warning);

        _cache = new InMemoryCacheClient(new InMemoryCacheClientOptions { LoggerFactory = Log });
        _messageBus = new InMemoryMessageBus(new InMemoryMessageBusOptions { LoggerFactory = Log });
        _workItemQueue = new InMemoryQueue<WorkItemData>(new InMemoryQueueOptions<WorkItemData> { LoggerFactory = Log });
        _configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        _client = _configuration.Client;
        _serializer = _configuration.Serializer;
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await EnsureReadyAsync(_client);
    }

    /// <summary>
    /// Checks every client, because a later one can use another cluster.
    /// </summary>
    internal static async Task EnsureReadyAsync(ElasticsearchClient client)
    {
        await client.WaitForReadyAsync(new CancellationTokenSource(TimeSpan.FromMinutes(1)).Token);
        await EnsureTestClusterAsync(client);
    }

    /// <summary>
    /// The <c>cluster.name</c> set in docker-compose.yml. These tests delete indexes, so they only run against a cluster with this name.
    /// </summary>
    internal const string TestClusterName = "foundatio-repositories-tests";

    internal static async Task EnsureTestClusterAsync(ElasticsearchClient client)
    {
        if (client.ElasticsearchClientSettings.NodePool.Nodes.Count > 1)
            throw new InvalidOperationException("ELASTICSEARCH_URL must be a single URL, because only one of the clusters behind several URLs would be checked before the tests delete indexes.");

        var response = await client.InfoAsync();
        if (response.IsValidResponse && String.Equals(response.ClusterName, TestClusterName, StringComparison.Ordinal))
            return;

        string actual = response.IsValidResponse ? $"is named '{response.ClusterName}'" : $"could not be identified (HTTP {response.ApiCallDetails.HttpStatusCode})";
        throw new InvalidOperationException(
            $"These tests delete indexes and only run against an Elasticsearch cluster named '{TestClusterName}'. The cluster at {response.ApiCallDetails.Uri?.Authority} {actual}. " +
            $"Start one with 'docker compose up -d elasticsearch', or set ELASTICSEARCH_URL to a disposable cluster started with 'cluster.name={TestClusterName}'.");
    }

    protected virtual async Task RemoveDataAsync(bool configureIndexes = true)
    {
        var minimumLevel = Log.DefaultLogLevel;
        Log.DefaultLogLevel = LogLevel.Warning;

        var sw = Stopwatch.StartNew();
        _logger.LogInformation("Starting remove data");

        await _workItemQueue.DeleteQueueAsync();
        await _configuration.DeleteIndexesAsync();
        await DeleteWildcardIndicesAsync("employee*");
        if (configureIndexes)
            await _configuration.ConfigureIndexesAsync(null, false);

        await _cache.RemoveAllAsync();
        _cache.ResetStats();
        await _client.Indices.RefreshAsync(Indices.All);
        _messageBus.ResetMessagesSent();
        sw.Stop();
        _logger.LogInformation("Done removing data {Duration:g}", sw.Elapsed);

        Log.DefaultLogLevel = minimumLevel;
    }

    protected async Task DeleteWildcardIndicesAsync(string pattern)
    {
        // Use GetAsync to resolve wildcards to actual index names to avoid issues with action.destructive_requires_name=true.
        // Note: ResolveIndexAsync sends a body in ES 9.x client which ES rejects; use GetAsync instead.
        var getResponse = await _client.Indices.GetAsync(Indices.Parse(pattern), d => d.IgnoreUnavailable());
        if (getResponse.IsValidResponse && getResponse.Indices != null && getResponse.Indices.Count > 0)
        {
            var indexNames = string.Join(",", getResponse.Indices.Keys);
            await _client.Indices.DeleteAsync(Indices.Parse(indexNames), i => i.IgnoreUnavailable());
        }
    }

    public override ValueTask DisposeAsync() => base.DisposeAsync();
}
