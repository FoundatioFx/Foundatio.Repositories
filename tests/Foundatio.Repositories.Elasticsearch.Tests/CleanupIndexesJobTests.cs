using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Xunit;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Checks the result of <see cref="CleanupIndexesJob"/> against a server that lists three expired indexes, and the
/// result of <see cref="MaintainIndexesJob"/> when it doesn't get its lock.
/// </summary>
public sealed class CleanupIndexesJobTests : TestWithLoggingBase
{
    private const string FirstIndex = "logstash-2020.01.01";
    private const string SecondIndex = "logstash-2020.01.02";
    private const string ThirdIndex = "logstash-2020.01.03";

    private int _deleteFailures;
    private bool _stopOnDeleteFailure;
    private IReadOnlyCollection<string>? _completedWith;

    public CleanupIndexesJobTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData(false)]
    // Guard, passes without the change: a client that throws already fails the run.
    [InlineData(true)]
    public async Task RunAsync_WhenIndexListingFails_ReturnsFailed(bool throwExceptions)
    {
        // Arrange
        var handler = new IndexHandler { Refuse = request => request.Method == HttpMethod.Get ? HttpStatusCode.InternalServerError : null };
        var job = CreateJob(handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(0, handler.DeleteCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenOneIndexDeleteFails_ReturnsFailedAfterDeletingTheOthers(bool throwExceptions)
    {
        // Arrange
        var handler = new IndexHandler { Refuse = request => IsDeleteOf(request, SecondIndex) ? HttpStatusCode.InternalServerError : null };
        var job = CreateJob(handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal([SecondIndex], handler.RemainingIndexes);
        Assert.Equal([FirstIndex, ThirdIndex], _completedWith);
    }

    [Fact]
    public async Task RunAsync_WhenIndexDeleteFailureStopsCleanup_ReturnsFailed()
    {
        // Arrange
        _stopOnDeleteFailure = true;
        var handler = new IndexHandler { Refuse = request => IsDeleteOf(request, FirstIndex) ? HttpStatusCode.InternalServerError : null };
        var job = CreateJob(handler);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal(3, handler.RemainingIndexes.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WhenOneIndexIsAlreadyDeleted_DeletesTheOthersAndReturnsSuccess(bool throwExceptions)
    {
        // Arrange
        var handler = new IndexHandler { MissingIndex = SecondIndex };
        var job = CreateJob(handler, throwExceptions);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Empty(handler.RemainingIndexes);
        Assert.Equal(0, _deleteFailures);
        Assert.Equal([FirstIndex, ThirdIndex], _completedWith);
    }

    [Fact]
    public async Task RunAsync_WhenDeleteLockIsUnavailable_ReturnsCancelledWithoutDeleting()
    {
        // Arrange
        var handler = new IndexHandler();
        var job = CreateJob(handler, lockProvider: new StubLockProvider(CreateLockProvider(), _ => false));

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(0, handler.DeleteCount);
        Assert.Empty(_completedWith!);
    }

    [Fact]
    public async Task RunAsync_WhenOneDeleteFailsAndAnotherGetsNoLock_ReturnsFailed()
    {
        // Arrange
        var handler = new IndexHandler { Refuse = request => IsDeleteOf(request, FirstIndex) ? HttpStatusCode.InternalServerError : null };
        var job = CreateJob(handler, lockProvider: new StubLockProvider(CreateLockProvider(), attempt => attempt is not 2));

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        AssertFailed(result);
        Assert.Equal([FirstIndex, SecondIndex], handler.RemainingIndexes.Order());
    }

    [Fact]
    public async Task RunAsync_WhenIndexMaintenanceLockIsUnavailable_ReturnsCancelled()
    {
        // Arrange. The configuration is never used, because the job doesn't get the lock.
        var job = new MaintainIndexesJob(null!, new StubLockProvider(CreateLockProvider(), _ => false), Log);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsCancelled);
    }

    [Theory]
    [InlineData(0, 2020)]
    [InlineData(3, 2100)]
    public async Task RunAsync_WhenNoIndexIsExpired_ReturnsSuccess(int indexCount, int indexYear)
    {
        // Arrange. Guard, passes without the change.
        var handler = new IndexHandler { IndexCount = indexCount, IndexYear = indexYear };
        var job = CreateJob(handler);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Equal(0, handler.DeleteCount);
    }

    [Fact]
    public async Task RunAsync_WhenEveryExpiredIndexIsDeleted_ReturnsSuccess()
    {
        // Arrange. Guard, passes without the change.
        var handler = new IndexHandler();
        var job = CreateJob(handler);

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Empty(handler.RemainingIndexes);
        Assert.Equal([FirstIndex, SecondIndex, ThirdIndex], _completedWith);
    }

    private static bool IsDeleteOf(HttpRequestMessage request, string index)
    {
        return request.Method == HttpMethod.Delete && request.RequestUri!.AbsolutePath.EndsWith($"/{index}", StringComparison.Ordinal);
    }

    private static void AssertFailed(JobResult result)
    {
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    private IJob CreateJob(HttpMessageHandler handler, bool throwExceptions = false, ILockProvider? lockProvider = null)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => handler));
        var client = new ElasticsearchClient(settings.ThrowExceptions(throwExceptions));
        return new RecordingCleanupIndexesJob(client, lockProvider ?? CreateLockProvider(), this);
    }

    private CacheLockProvider CreateLockProvider()
    {
        return new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
    }

    private sealed class RecordingCleanupIndexesJob(ElasticsearchClient client, ILockProvider lockProvider, CleanupIndexesJobTests test)
        : CleanupIndexesJob(client, lockProvider, TimeProvider.System, test.Log)
    {
        public override async Task<bool> OnIndexDeleteFailure(string indexName, TimeSpan duration, DeleteIndexResponse? response, Exception? ex)
        {
            test._deleteFailures++;
            return await base.OnIndexDeleteFailure(indexName, duration, response, ex) && !test._stopOnDeleteFailure;
        }

        public override Task OnCompleted(IReadOnlyCollection<string> deletedIndexes, TimeSpan duration)
        {
            test._completedWith = deletedIndexes;
            return base.OnCompleted(deletedIndexes, duration);
        }
    }

    /// <summary>Hands out the lock of <paramref name="inner"/> for the attempts that <paramref name="isAvailable"/> allows, counted from 1.</summary>
    private sealed class StubLockProvider(ILockProvider inner, Func<int, bool> isAvailable) : ILockProvider
    {
        private int _attempts;

        public Task<ILock?> TryAcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default)
        {
            return isAvailable(++_attempts) ? inner.TryAcquireAsync(resource, timeUntilExpires, releaseOnDispose, cancellationToken) : Task.FromResult<ILock?>(null);
        }

        public Task<ILock> AcquireAsync(string resource, TimeSpan? timeUntilExpires = null, bool releaseOnDispose = true, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> IsLockedAsync(string resource) => inner.IsLockedAsync(resource);
        public Task ReleaseAsync(string resource, string lockId) => inner.ReleaseAsync(resource, lockId);
        public Task ReleaseAsync(string resource) => inner.ReleaseAsync(resource);
        public Task RenewAsync(string resource, string lockId, TimeSpan? timeUntilExpires = null) => inner.RenewAsync(resource, lockId, timeUntilExpires);
    }

    /// <summary>Lists the indexes and deletes them one by one, like Elasticsearch.</summary>
    private sealed class IndexHandler : HttpMessageHandler
    {
        private HashSet<string>? _remainingIndexes;

        public int DeleteCount { get; private set; }

        /// <summary>The status of a request that Elasticsearch refuses, or null for a request that it answers.</summary>
        public Func<HttpRequestMessage, HttpStatusCode?> Refuse { get; init; } = _ => null;

        public int IndexCount { get; init; } = 3;
        public int IndexYear { get; init; } = 2020;

        /// <summary>An index that is listed but no longer exists.</summary>
        public string? MissingIndex { get; init; }

        public HashSet<string> RemainingIndexes => _remainingIndexes ??= IndexNames.Where(i => !String.Equals(i, MissingIndex)).ToHashSet();

        private IEnumerable<string> IndexNames => Enumerable.Range(1, IndexCount).Select(i => $"logstash-{IndexYear}.01.0{i}");

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var statusCode = Refuse(request) ?? HttpStatusCode.OK;
            var indexes = IndexNames.Select(i => $$$""" "{{{i}}}":{"aliases":{}} """);
            string content = $$"""{{{String.Join(',', indexes)}}}""";
            if (request.Method == HttpMethod.Delete)
            {
                DeleteCount++;
                content = """{"acknowledged":true}""";
                if (statusCode is HttpStatusCode.OK && !RemainingIndexes.Remove(Uri.UnescapeDataString(request.RequestUri!.Segments[^1])))
                    statusCode = HttpStatusCode.NotFound;
            }

            // Without the error in the body the client takes a 404 for an answer.
            if (statusCode is not HttpStatusCode.OK)
                content = $$"""{"error":{"type":"exception","reason":"refused"},"status":{{(int)statusCode}}}""";

            var response = new HttpResponseMessage(statusCode)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }
}
