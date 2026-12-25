using System;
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
using Microsoft.Extensions.Logging;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class JobLogScopeTests : TestWithLoggingBase
{
    private readonly ILockProvider _lockProvider;

    public JobLogScopeTests(ITestOutputHelper output) : base(output)
    {
        _lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
    }

    [Fact]
    public async Task CleanupIndexesJob_WhenDeletesFail_ScopesEachFailureToItsIndex()
    {
        // Arrange
        var client = CreateClient("""{"logstash-2020.01.01":{"aliases":{}},"logstash-2020.01.02":{"aliases":{}}}""");
        var job = new CleanupIndexesJob(client, _lockProvider, TimeProvider.System, Log);

        // Act
        await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.Equal("logstash-2020.01.01", GetScope("Failed to delete index logstash-2020.01.01")["IndexName"]);
        Assert.Equal("logstash-2020.01.02", GetScope("Failed to delete index logstash-2020.01.02")["IndexName"]);
        Assert.Empty(GetEntry("Finished cleaning up").Scopes);
    }

    [Fact]
    public async Task CleanupSnapshotJob_WhenDeletesFail_ScopesRetriesAndFailuresToTheRepository()
    {
        // Arrange
        var client = CreateClient("""{"snapshots":[{"snapshot":"old","uuid":"1","indices":[],"data_streams":[],"state":"SUCCESS","end_time":"2020-01-01T00:00:00.000Z"}],"total":1,"remaining":0}""");
        var job = new CleanupSnapshotJob(client, Log);
        job.AddRepository("first", TimeSpan.FromDays(1));
        job.AddRepository("second", TimeSpan.FromDays(1));

        // Act
        await job.RunAsync(TestCancellationToken);

        // Assert
        string[] expected = ["first", "second"];
        Assert.Equal(expected, GetScopeValues("Retrying 2nd attempt", "Repository"));
        Assert.Equal(expected, GetScopeValues("Failed to delete snapshot(s) old", "Repository").Distinct());
        Assert.Empty(GetEntry("Finished snapshot cleanup").Scopes);
    }

    [Fact]
    public async Task SnapshotJob_WhenSnapshotFails_ScopesRetriesToTheSnapshot()
    {
        // Arrange
        var client = CreateClient("""{"data":{"type":"fs","settings":{"location":"data"}}}""");
        var job = new SnapshotJob(client, _lockProvider, TimeProvider.System, Log);

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => job.RunAsync(TestCancellationToken));

        // Assert
        var scope = GetScope("Retrying 2nd attempt");
        Assert.Equal("data", scope["Repository"]);
        Assert.Equal($"Starting data snapshot {scope["SnapshotName"]}...", GetEntry("Starting data snapshot").Message);
    }

    private LogEntry GetEntry(string message)
    {
        return Assert.Single(Log.LogEntries, e => e.Message.StartsWith(message, StringComparison.Ordinal));
    }

    private LogState GetScope(string message)
    {
        return Assert.IsType<LogState>(Assert.Single(GetEntry(message).Scopes));
    }

    private object?[] GetScopeValues(string message, string property)
    {
        return Log.LogEntries
            .Where(e => e.Message.StartsWith(message, StringComparison.Ordinal))
            .Select(e => Assert.IsType<LogState>(Assert.Single(e.Scopes))[property])
            .ToArray();
    }

    /// <summary>Creates a client whose reads return <paramref name="json"/> and whose writes fail.</summary>
    private static ElasticsearchClient CreateClient(string json)
    {
        var invoker = new HttpRequestInvoker((_, _) => new StubHandler(json));
        return new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), invoker));
    }

    private sealed class StubHandler(string json) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            bool isRead = request.Method == HttpMethod.Get;
            var response = new HttpResponseMessage(isRead ? HttpStatusCode.OK : HttpStatusCode.InternalServerError)
            {
                RequestMessage = request,
                Content = new StringContent(isRead ? json : "{}", Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
