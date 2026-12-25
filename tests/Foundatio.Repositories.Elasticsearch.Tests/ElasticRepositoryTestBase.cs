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

    private static bool _elasticsearchReady;
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        if (!_elasticsearchReady)
            await _client.WaitForReadyAsync(new CancellationTokenSource(TimeSpan.FromMinutes(1)).Token);

        _elasticsearchReady = true;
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

    protected async Task<AsyncDisposableAction> CreateIndexesAsync(params string[] names)
    {
        foreach (string name in names)
        {
            var response = await _client.Indices.CreateAsync(name, cancellationToken: TestCancellationToken);
            Assert.True(response.IsValidResponse, response.DebugInformation);
        }

        return new AsyncDisposableAction(async () => await _client.Indices.DeleteAsync(Indices.Parse(String.Join(",", names)), d => d.IgnoreUnavailable()));
    }

    protected async Task AddAliasesAsync(string index, params string[] aliases)
    {
        foreach (string alias in aliases)
        {
            var response = await _client.Indices.PutAliasAsync(index, alias, TestCancellationToken);
            Assert.True(response.IsValidResponse, response.DebugInformation);
        }
    }

    public override ValueTask DisposeAsync() => base.DisposeAsync();
}
