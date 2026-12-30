using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Xunit;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests.Extensions;

public sealed class LoggerExtensionsTests : TestWithLoggingBase
{
    public LoggerExtensionsTests(ITestOutputHelper output) : base(output)
    {
    }

    [Fact]
    public void LogErrorRequest_WithoutResponse_LogsTheExceptionAndArguments()
    {
        // Arrange
        var exception = new InvalidOperationException("delete failed");

        // Act
        _logger.LogErrorRequest(exception, null, "Failed to delete index {IndexName}", "employees-v1");

        // Assert
        var entry = Assert.Single(Log.LogEntries);
        Assert.Equal(LogLevel.Error, entry.LogLevel);
        Assert.Same(exception, entry.Exception);
        var state = Assert.IsAssignableFrom<IReadOnlyList<KeyValuePair<string, object?>>>(entry.State);
        Assert.Contains(new KeyValuePair<string, object?>("IndexName", "employees-v1"), state);
    }

    [Fact]
    public void LogErrorRequest_WithResponseThatHasNoException_LogsTheCallersException()
    {
        // Arrange
        var exception = new InvalidOperationException("delete failed");

        // Act
        _logger.LogErrorRequest(exception, new DeleteIndexResponse(), "Failed to delete index {IndexName}", "employees-v1");

        // Assert
        var entry = Assert.Single(Log.LogEntries);
        Assert.Equal(LogLevel.Error, entry.LogLevel);
        Assert.Same(exception, entry.Exception);
    }

    [Fact]
    public async Task LogErrorRequest_WhenCleanupJobDeleteThrows_LogsTheException()
    {
        // Arrange
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => new FailingDeleteHandler()));
        var lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
        var job = new CleanupIndexesJob(new ElasticsearchClient(settings.ThrowExceptions()), lockProvider, TimeProvider.System, Log);

        // Act
        await job.RunAsync(TestCancellationToken);

        // Assert
        var entry = Assert.Single(Log.LogEntries, e => e.Exception is TransportException);
        Assert.Equal(LogLevel.Error, entry.LogLevel);
    }

    /// <summary>Lists one expired index and fails every delete.</summary>
    private sealed class FailingDeleteHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            bool isDelete = request.Method == HttpMethod.Delete;
            var response = new HttpResponseMessage(isDelete ? HttpStatusCode.InternalServerError : HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(isDelete ? "{}" : """{"logstash-2020.01.01":{"aliases":{}}}""", Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
