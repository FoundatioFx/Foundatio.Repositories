using System;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Snapshot;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Runs <see cref="SnapshotJob"/> against a filesystem snapshot repository on the server. The server needs
/// <c>path.repo</c>, which docker-compose.yml sets. Without it the tests are skipped, and on GitHub Actions they fail.
/// </summary>
[Collection(SnapshotRepositoryCollection.Name)]
public sealed class SnapshotJobRepositoryTests : ElasticRepositoryTestBase
{
    private readonly string _repository = $"snapshot-job-{Guid.NewGuid():N}";
    private readonly SnapshotJobTests.SkippingTimeProvider _clock = new(TimeSpan.FromMilliseconds(20));
    private readonly string _snapshotName;
    private readonly string _index;
    private bool _repositoryRegistered;
    private bool _indexCreated;

    public SnapshotJobRepositoryTests(ITestOutputHelper output) : base(output)
    {
        _snapshotName = $"{_repository}-{_clock.GetUtcNow():yyyy-MM-dd-HH-mm}";
        _index = $"{_repository}-data";
    }

    [Fact]
    public async Task RunAsync_WithFilesystemRepository_ReturnsSuccess()
    {
        // Arrange. Guard, passes without the change.
        await RegisterRepositoryAsync();
        await CreateIndexAsync(allocatePrimary: true);
        var job = CreateJob();

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        var snapshots = await _client.Snapshot.GetAsync(_repository, _snapshotName, TestCancellationToken);
        Assert.NotNull(snapshots.Snapshots);
        Assert.Equal("SUCCESS", Assert.Single(snapshots.Snapshots).State);
    }

    [Fact]
    public async Task RunAsync_WhenSnapshotIsPartial_ReturnsFailed()
    {
        // Arrange. The job waits for the snapshot that already has its name, as it does when another instance started it.
        await RegisterRepositoryAsync();
        await CreateIndexAsync(allocatePrimary: false);
        var partialSnapshot = await _client.Snapshot.CreateAsync(_repository, _snapshotName, d => d.Indices(_index).IncludeGlobalState(false).Partial().WaitForCompletion(), TestCancellationToken);
        Assert.Equal("PARTIAL", partialSnapshot.Snapshot?.State);
        var job = CreateJob();

        // Act
        var result = await job.RunAsync(TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    [Fact]
    public async Task RunAsync_WhenIncludedIndexHasNoPrimary_DoesNotReturnSuccess()
    {
        // Arrange. Guard, passes without the change: Elasticsearch refuses the snapshot and the job throws.
        await RegisterRepositoryAsync();
        await CreateIndexAsync(allocatePrimary: false);
        var job = CreateJob();

        // Act
        var result = await job.TryRunAsync(TestCancellationToken);

        // Assert
        Assert.False(result.IsSuccess);
        Assert.False(result.IsCancelled);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_repositoryRegistered)
        {
            await _client.Snapshot.DeleteAsync(_repository, _snapshotName);
            await _client.Snapshot.DeleteRepositoryAsync(_repository);
        }

        if (_indexCreated)
            await _client.Indices.DeleteAsync(_index);

        await base.DisposeAsync();
    }

    private async Task RegisterRepositoryAsync()
    {
        var response = await _client.Snapshot.CreateRepositoryAsync(
            new CreateRepositoryRequest(_repository, new SharedFileSystemRepository { Settings = new SharedFileSystemRepositorySettings { Location = _repository } }), TestCancellationToken);
        _repositoryRegistered = response.IsValidResponse;
        if (_repositoryRegistered)
            return;

        string reason = $"Elasticsearch refused to register a filesystem snapshot repository (HTTP {response.ApiCallDetails.HttpStatusCode}). Start it with path.repo set, as docker-compose.yml does.";
        if (String.Equals(Environment.GetEnvironmentVariable("GITHUB_ACTIONS"), "true", StringComparison.OrdinalIgnoreCase))
            Assert.Fail(reason);

        Assert.Skip(reason);
    }

    private async Task CreateIndexAsync(bool allocatePrimary)
    {
        _indexCreated = true;
        if (allocatePrimary)
        {
            var response = await _client.Indices.CreateAsync(_index, c => c.Settings(s => s.NumberOfShards(1).NumberOfReplicas(0)), TestCancellationToken);
            Assert.True(response.IsValidResponse);
            var document = await _client.IndexAsync(new { name = "snapshot" }, i => i.Index(_index), TestCancellationToken);
            Assert.True(document.IsValidResponse);
            return;
        }

        // No node has this name, so the primary is never allocated. A refresh of all indexes waits a minute for an open
        // index in that state, so close it at once.
        var unallocated = await _client.Indices.CreateAsync(_index, c => c
            .Settings(s => s.NumberOfShards(1).NumberOfReplicas(0).AddOtherSetting("index.routing.allocation.require._name", "no-such-node"))
            .WaitForActiveShards(0), TestCancellationToken);
        Assert.True(unallocated.IsValidResponse);
        var closed = await _client.Indices.CloseAsync(_index, c => c.WaitForActiveShards(0), TestCancellationToken);
        Assert.True(closed.IsValidResponse);
    }

    private SnapshotJob CreateJob()
    {
        return new RepositorySnapshotJob(_client, new CacheLockProvider(_cache, _messageBus, Log), _clock, Log, _repository, _index);
    }

    private sealed class RepositorySnapshotJob : SnapshotJob
    {
        public RepositorySnapshotJob(ElasticsearchClient client, ILockProvider lockProvider, TimeProvider timeProvider, ILoggerFactory loggerFactory, string repository, string index)
            : base(client, lockProvider, timeProvider, loggerFactory)
        {
            Repository = repository;
            IncludedIndexes.Add(index);
        }
    }
}

/// <summary>
/// For tests that leave an index without its primary. Other test classes refresh all indexes, which waits a minute for
/// such an index, so these tests don't run alongside them.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class SnapshotRepositoryCollection
{
    public const string Name = "Snapshot repository";
}
