using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Xunit;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class SnapshotNameTests : TestWithLoggingBase
{
    private const string ExpectedName = "data-2026-10-05-12-30";

    private readonly FakeTimeProvider _timeProvider = new(new DateTimeOffset(2026, 10, 5, 12, 30, 0, TimeSpan.Zero));
    private readonly RejectSnapshotsHandler _handler = new();
    private readonly ElasticsearchClient _client;

    public SnapshotNameTests(ITestOutputHelper output) : base(output)
    {
        var nodePool = new SingleNodePool(new Uri("http://elasticsearch.test:9200"));
        _client = new ElasticsearchClient(new ElasticsearchClientSettings(nodePool, new HttpRequestInvoker((_, _) => _handler)));
    }

    [Fact]
    public async Task RunAsync_WithNonGregorianCulture_UsesGregorianSnapshotNameAsync()
    {
        // Arrange
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("th-TH");
        using var cache = new InMemoryCacheClient();
        using var messageBus = new InMemoryMessageBus();
        var job = new SnapshotJob(_client, new CacheLockProvider(cache, messageBus), _timeProvider, Log);

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => job.RunAsync(TestCancellationToken));

        // Assert
        Assert.Equal([ExpectedName], _handler.SnapshotNames.Distinct());
    }

    [Fact]
    public async Task CreateSnapshotAsync_WithNonGregorianCulture_UsesGregorianSnapshotNameAsync()
    {
        // Arrange
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("th-TH");
        var utility = new ElasticUtility(_client, _timeProvider, _logger);

        // Act
        bool created = await utility.CreateSnapshotAsync(new CreateSnapshotOptions { Repository = "data" });

        // Assert
        Assert.False(created);
        Assert.Equal([ExpectedName], _handler.SnapshotNames.Distinct());
    }

    /// <summary>
    /// Records the name of each requested snapshot and rejects it, so that callers don't wait for it to complete.
    /// </summary>
    private sealed class RejectSnapshotsHandler : HttpMessageHandler
    {
        public ConcurrentQueue<string> SnapshotNames { get; } = new();

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string name = request.RequestUri!.Segments.Last();
            if (request.Method == HttpMethod.Put)
            {
                SnapshotNames.Enqueue(name);
                return Task.FromResult(CreateResponse(HttpStatusCode.InternalServerError, "{}"));
            }

            return Task.FromResult(CreateResponse(HttpStatusCode.OK, String.Equals(name, "data")
                ? """{ "data": { "type": "fs", "settings": { "location": "backups" } } }"""
                : """{ "snapshots": [], "total": 0, "remaining": 0 }"""));
        }

        private static HttpResponseMessage CreateResponse(HttpStatusCode statusCode, string json)
        {
            var response = new HttpResponseMessage(statusCode) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }
    }
}
