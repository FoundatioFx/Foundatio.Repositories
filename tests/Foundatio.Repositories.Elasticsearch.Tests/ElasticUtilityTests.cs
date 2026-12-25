using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Xunit;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticUtilityTests : TestWithLoggingBase
{
    public ElasticUtilityTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData("SUCCESS", true)]
    [InlineData("PARTIAL", false)]
    [InlineData("FAILED", false)]
    public async Task CreateSnapshotAsync_WhenSnapshotEnds_ReturnsWhetherItSucceeded(string state, bool expected)
    {
        // Arrange
        var utility = CreateUtility(request => request.Method == HttpMethod.Put ? """{"accepted":true}""" : request.RequestUri!.AbsolutePath switch
        {
            "/_snapshot/data" => """{"data":{"type":"fs","settings":{"location":"data"}}}""",
            "/_tasks" => """{"nodes":{}}""",
            _ => $$"""{"snapshots":[{"snapshot":"backup","uuid":"1","state":"{{state}}","indices":[],"data_streams":[]}],"total":1,"remaining":0}"""
        });

        // Act
        bool succeeded = await utility.CreateSnapshotAsync(new CreateSnapshotOptions { Repository = "data", Name = "backup" });

        // Assert
        Assert.Equal(expected, succeeded);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CreateSnapshotAsync_WhenOneRequestFailsWhileWaiting_KeepsWaiting(bool throwExceptions)
    {
        // Arrange
        var timeProvider = new FakeTimeProvider();
        bool isCreated = false;
        int statusRequests = 0;
        var utility = CreateUtility(request =>
        {
            if (request.Method == HttpMethod.Put)
            {
                isCreated = true;
                return """{"accepted":true}""";
            }

            switch (request.RequestUri!.AbsolutePath)
            {
                case "/_snapshot/data":
                    return """{"data":{"type":"fs","settings":{"location":"data"}}}""";
                case "/_tasks":
                    return """{"nodes":{}}""";
            }

            if (!isCreated)
                return """{"snapshots":[],"total":0,"remaining":0}""";

            statusRequests++;
            if (statusRequests is 1)
                throw new HttpRequestException("Connection refused");

            string state = statusRequests is 2 ? "IN_PROGRESS" : "SUCCESS";
            return $$"""{"snapshots":[{"snapshot":"backup","uuid":"1","state":"{{state}}","indices":[],"data_streams":[]}],"total":1,"remaining":0}""";
        }, timeProvider, throwExceptions);

        // Act
        var createTask = utility.CreateSnapshotAsync(new CreateSnapshotOptions { Repository = "data", Name = "backup" });
        while (!createTask.IsCompleted)
        {
            timeProvider.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1, TestCancellationToken);
        }

        // Assert
        Assert.True(await createTask);
    }

    [Theory]
    [InlineData(""" "response":{"updated":1,"failures":[]} """, true)]
    [InlineData(""" "error":{"type":"script_exception","reason":"runtime error"} """, false)]
    [InlineData(""" "response":{"updated":0,"failures":[{"index":"employees","id":"1","cause":{"type":"version_conflict_engine_exception","reason":"version conflict"},"status":409}]} """, false)]
    [InlineData(""" "response":{"updated":0,"canceled":"by user request","failures":[]} """, false)]
    public async Task WaitForTaskAsync_WhenTaskEnds_ReturnsWhetherItSucceeded(string outcome, bool expected)
    {
        // Arrange
        var utility = CreateUtility(_ => $$$"""
            {
                "completed":true,
                "task":{"node":"node","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{}},
                {{{outcome}}}
            }
            """);

        // Act
        bool succeeded = await utility.WaitForTaskAsync("node:1");

        // Assert
        Assert.Equal(expected, succeeded);
    }

    private ElasticUtility CreateUtility(Func<HttpRequestMessage, string> getContent, TimeProvider? timeProvider = null, bool throwExceptions = false)
    {
        var invoker = new HttpRequestInvoker((_, _) => new StubHandler(getContent));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), invoker).ThrowExceptions(throwExceptions));
        return new ElasticUtility(client, timeProvider ?? TimeProvider.System, _logger);
    }

    private sealed class StubHandler(Func<HttpRequestMessage, string> getContent) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(getContent(request), Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
