using System;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.Snapshot;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Runs <see cref="ElasticUtility"/> against the server. The snapshot test needs <c>path.repo</c>, which
/// docker-compose.yml sets. Without it the test is skipped, and on GitHub Actions it fails.
/// </summary>
public sealed class ElasticUtilityRepositoryTests : ElasticRepositoryTestBase
{
    private readonly string _name = $"elastic-utility-{Guid.NewGuid():N}";
    private readonly ElasticUtility _utility;
    private bool _repositoryRegistered;

    public ElasticUtilityRepositoryTests(ITestOutputHelper output) : base(output)
    {
        _utility = new ElasticUtility(_client, _logger);
    }

    [Fact]
    public async Task CreateSnapshotAsync_WithFilesystemRepository_ReturnsWhetherItSucceeded()
    {
        // Arrange. Guard, passes without the change.
        await RegisterRepositoryAsync();
        await CreateIndexAsync();
        var options = new CreateSnapshotOptions { Repository = _name, Name = "backup", Indices = [_name] };

        // Act
        bool created = await _utility.CreateSnapshotAsync(options);
        bool createdAgain = await _utility.CreateSnapshotAsync(options);

        // Assert
        Assert.True(created);
        Assert.False(createdAgain);
        var snapshots = await _client.Snapshot.GetAsync(_name, "backup", TestCancellationToken);
        Assert.NotNull(snapshots.Snapshots);
        Assert.Equal("SUCCESS", Assert.Single(snapshots.Snapshots).State);
    }

    [Theory]
    // Guard, passes without the change.
    [InlineData("ctx._source.name = 'changed';", true)]
    [InlineData("throw new IllegalArgumentException('refused');", false)]
    // The mapping is strict, so the server refuses the document but not the task.
    [InlineData("ctx._source.unknown = 1;", false)]
    public async Task WaitForTaskAsync_WithUpdateByQuery_ReturnsWhetherItSucceeded(string script, bool expected)
    {
        // Arrange
        await CreateIndexAsync();
        var started = await _client.UpdateByQueryAsync(_name, d => d.Script(s => s.Source(script)).WaitForCompletion(false), TestCancellationToken);
        Assert.True(started.IsValidResponse);
        Assert.NotNull(started.Task);

        // Act
        bool succeeded = await _utility.WaitForTaskAsync(started.Task.ToString()!, waitInterval: TimeSpan.FromMilliseconds(100));

        // Assert
        Assert.Equal(expected, succeeded);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_repositoryRegistered)
        {
            await _client.Snapshot.DeleteAsync(_name, "backup");
            await _client.Snapshot.DeleteRepositoryAsync(_name);
        }

        await _client.Indices.DeleteAsync(_name, d => d.IgnoreUnavailable());
        await base.DisposeAsync();
    }

    private async Task RegisterRepositoryAsync()
    {
        var response = await _client.Snapshot.CreateRepositoryAsync(
            new CreateRepositoryRequest(_name, new SharedFileSystemRepository { Settings = new SharedFileSystemRepositorySettings { Location = _name } }), TestCancellationToken);
        _repositoryRegistered = response.IsValidResponse;
        if (_repositoryRegistered)
            return;

        string reason = $"Elasticsearch refused to register a filesystem snapshot repository (HTTP {response.ApiCallDetails.HttpStatusCode}). Start it with path.repo set, as docker-compose.yml does.";
        if (String.Equals(Environment.GetEnvironmentVariable("GITHUB_ACTIONS"), "true", StringComparison.OrdinalIgnoreCase))
            Assert.Fail(reason);

        Assert.Skip(reason);
    }

    private async Task CreateIndexAsync()
    {
        var index = await _client.Indices.CreateAsync(_name, c => c
            .Settings(s => s.NumberOfShards(1).NumberOfReplicas(0))
            .Mappings(m => m.Dynamic(DynamicMapping.Strict).Properties(p => p.Keyword("name"))), TestCancellationToken);
        Assert.True(index.IsValidResponse);
        var document = await _client.IndexAsync(new { name = "original" }, i => i.Index(_name).Refresh(Refresh.True), TestCancellationToken);
        Assert.True(document.IsValidResponse);
    }
}
