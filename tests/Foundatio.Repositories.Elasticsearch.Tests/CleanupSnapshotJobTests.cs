using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class CleanupSnapshotJobTests : TestWithLoggingBase
{
    public CleanupSnapshotJobTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData("01:SUCCESS 02:SUCCESS 03:PARTIAL 04:FAILED 05:IN_PROGRESS", "01 03 04")]
    [InlineData("01:PARTIAL 02:PARTIAL 03:FAILED", "01 03")]
    // Guard, passes without the change: the kept snapshot goes once a newer one has succeeded.
    [InlineData("01:SUCCESS 02:FAILED 30:SUCCESS", "01 02")]
    public async Task RunAsync_WithExpiredSnapshots_KeepsNewestSuccessfulOrElsePartialSnapshot(string snapshots, string expectedDeleted)
    {
        // Arrange
        var handler = new SnapshotRepositoryHandler(snapshots);
        var job = CreateJob(handler);

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(expectedDeleted.Split(' '), handler.DeletedSnapshots);
    }

    [Fact]
    public async Task RunAsync_WhenOnlySuccessfulSnapshotIsExpired_KeepsItWithWarningInsteadOfError()
    {
        // Arrange
        var handler = new SnapshotRepositoryHandler("01:SUCCESS 30:FAILED 31:PARTIAL");
        var job = CreateJob(handler);

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Empty(handler.DeletedSnapshots);
        Assert.Contains(Log.LogEntries, e => e.LogLevel is LogLevel.Warning);
        Assert.DoesNotContain(Log.LogEntries, e => e.LogLevel >= LogLevel.Error);
    }

    private CleanupSnapshotJob CreateJob(HttpMessageHandler handler)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler));
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2026, 1, 31, 12, 0, 0, TimeSpan.Zero));
        var job = new CleanupSnapshotJob(new ElasticsearchClient(settings), timeProvider, Log);
        job.AddRepository("data", TimeSpan.FromDays(3));
        return job;
    }

    /// <summary>
    /// A snapshot repository whose snapshots are given as "day:state" pairs. A snapshot is named after the day of
    /// January 2026 on which it ended.
    /// </summary>
    private sealed class SnapshotRepositoryHandler(string snapshots) : HttpMessageHandler
    {
        public List<string> DeletedSnapshots { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string content = """{"acknowledged":true}""";
            if (request.Method == HttpMethod.Delete)
            {
                DeletedSnapshots.AddRange(Uri.UnescapeDataString(request.RequestUri!.Segments[^1]).Split(','));
            }
            else
            {
                var items = snapshots.Split(' ').Select(s => s.Split(':')).Select(s => $$"""{"snapshot":"{{s[0]}}","uuid":"{{s[0]}}","state":"{{s[1]}}","indices":[],"data_streams":[],"end_time":"2026-01-{{s[0]}}T00:00:00.000Z"}""").ToList();
                content = $$"""{"snapshots":[{{String.Join(',', items)}}],"total":{{items.Count}},"remaining":0}""";
            }

            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
