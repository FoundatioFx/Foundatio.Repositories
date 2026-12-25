using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class MaintenanceJobLockTests : TestWithLoggingBase
{
    public MaintenanceJobLockTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData(typeof(SnapshotJob))]
    [InlineData(typeof(CleanupIndexesJob))]
    [InlineData(typeof(MaintainIndexesJob))]
    public async Task RunAsync_WhenLockIsUnavailable_ReturnsCancelledWithMessage(Type jobType)
    {
        // Arrange
        var handler = new ReadOnlyHandler();
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler)));
        var lockProvider = new UnavailableLockProvider();
        IJob job = jobType.Name switch
        {
            nameof(SnapshotJob) => new SnapshotJob(client, lockProvider, TimeProvider.System, Log),
            nameof(CleanupIndexesJob) => new CleanupIndexesJob(client, lockProvider, TimeProvider.System, Log),
            _ => new MaintainIndexesJob(null!, lockProvider, Log)
        };

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.False(result.IsSuccess);
        Assert.Contains("lock", result.Message);
    }

    private sealed class UnavailableLockProvider : ILockProvider
    {
        public Task<ILock> AcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<ILock?> TryAcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => Task.FromResult<ILock?>(null);
        public Task<bool> IsLockedAsync(string resource) => Task.FromResult(true);
        public Task ReleaseAsync(string resource, string lockId) => Task.CompletedTask;
        public Task ReleaseAsync(string resource) => Task.CompletedTask;
        public Task RenewAsync(string resource, string lockId, TimeSpan? timeUntilExpires = null) => Task.CompletedTask;
    }

    /// <summary>Has a snapshot repository and an expired index, and rejects every write.</summary>
    private sealed class ReadOnlyHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != System.Net.Http.HttpMethod.Get)
                throw new InvalidOperationException($"Unexpected {request.Method} {request.RequestUri}");

            bool isSnapshot = request.RequestUri!.AbsolutePath.StartsWith("/_snapshot", StringComparison.Ordinal);
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(isSnapshot ? """{"data":{"type":"fs","settings":{"location":"data"}}}""" : """{"logstash-2020.01.01":{"aliases":{}}}""", Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
