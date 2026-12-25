using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Xunit;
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

    [Fact]
    public async Task WaitForTaskAsync_WhenTaskEndsWithError_ReturnsFalse()
    {
        // Arrange
        var utility = CreateUtility(_ => """
            {
                "completed":true,
                "task":{"node":"node","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{}},
                "error":{"type":"script_exception","reason":"runtime error"}
            }
            """);

        // Act
        bool succeeded = await utility.WaitForTaskAsync("node:1");

        // Assert
        Assert.False(succeeded);
    }

    private ElasticUtility CreateUtility(Func<HttpRequestMessage, string> getContent)
    {
        var invoker = new HttpRequestInvoker((_, _) => new StubHandler(getContent));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), invoker));
        return new ElasticUtility(client, _logger);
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
