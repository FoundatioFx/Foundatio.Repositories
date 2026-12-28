using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class IndexCompatibilityTests : ElasticRepositoryTestBase
{
    private readonly string _name = $"compat-{Guid.NewGuid():N}";

    public IndexCompatibilityTests(ITestOutputHelper output) : base(output) { }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithVersionedIndex_ReturnsRetainedVersionsAndErrorIndexes()
    {
        // Arrange
        using var index = new VersionedIndex<object>(_configuration, _name, 2);
        await using var _ = await CreateIndexesAsync($"{_name}-v1", $"{_name}-v2", $"{_name}-v2-error", $"{_name}-v1-other", $"{_name}-viewers");

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([$"{_name}-v1", $"{_name}-v2", $"{_name}-v2-error"], results.Select(r => r.Name).Order());
        Assert.All(results, r =>
        {
            Assert.Equal(r.ServerMajor, r.CreatedMajor);
            Assert.False(r.RequiresReindex);
        });
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithTimeSeriesIndex_ReturnsEveryPartitionOnDisk()
    {
        // Arrange
        using var index = new MonthlyIndex<object>(_configuration, _name, 2) { MaxIndexAge = TimeSpan.FromDays(31) };
        string closed = $"{_name}-v2-2020.01";
        string hidden = $"{_name}-v2-2020.02";
        string retainedDaily = $"{_name}-v1-2019.12.31";
        await using var _ = await CreateIndexesAsync(closed, hidden, retainedDaily);
        Assert.True((await _client.Indices.CloseAsync(closed, TestCancellationToken)).IsValidResponse);
        Assert.True((await _client.Indices.PutSettingsAsync(hidden, s => s.Settings(i => i.Hidden(true)), TestCancellationToken)).IsValidResponse);

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([retainedDaily, closed, hidden], results.Select(r => r.Name).Order());
    }

    [Theory]
    [InlineData("plain", "", "-replacement")]
    [InlineData("versioned", "-v1", "-replacement")]
    [InlineData("daily", "-v1-2024.01.15", "-replacement")]
    [InlineData("versioned", "", "-v1-es8")]
    [InlineData("versioned", "", "-restored")]
    public async Task GetIndexCompatibilityAsync_WhenIndexIsOnlyKnownByItsAlias_ReturnsPhysicalIndex(string kind, string aliasSuffix, string physicalSuffix)
    {
        // Arrange
        using Configuration.Index index = kind switch
        {
            "versioned" => new VersionedIndex<object>(_configuration, _name),
            "daily" => new DailyIndex<object>(_configuration, _name),
            _ => new Index<object>(_configuration, _name)
        };
        string physicalName = physicalSuffix is "-replacement" ? $"replacement-{_name}" : $"{_name}{physicalSuffix}";
        await using var _ = await CreateIndexesAsync(physicalName, $"{_name}-archive");
        var aliasResponse = await _client.Indices.PutAliasAsync(physicalName, $"{_name}{aliasSuffix}", TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse, aliasResponse.GetErrorMessage());

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal(physicalName, Assert.Single(results).Name);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenAnotherIndexIsNamedLikeAVersion_ReportsEachPhysicalIndexOnce()
    {
        // Arrange
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, _name, 2);
        var other = new DailyIndex(configuration, $"{_name}-v2");
        configuration.AddIndex(index);
        configuration.AddIndex(other);

        string partition = $"{_name}-v2-2024.01.15";
        string otherPartition = $"{_name}-v2-v1-2024.01.15";
        string otherReplacement = $"replacement-{_name}";
        await using var _ = await CreateIndexesAsync(partition, otherPartition, otherReplacement);
        await AddAliasesAsync(otherReplacement, other.Name, $"{_name}-v2-v1-2024.01.16");

        // Act
        var results = await index.GetIndexCompatibilityAsync(TestCancellationToken);
        var otherResults = await other.GetIndexCompatibilityAsync(TestCancellationToken);

        // Assert
        Assert.Equal([partition], results.Select(r => r.Name));
        Assert.Equal([otherPartition, otherReplacement], otherResults.Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithConfiguration_ReturnsConfiguredOrSpecifiedIndexes()
    {
        // Arrange
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var versioned = new VersionedIndex<object>(configuration, _name, 2);
        configuration.AddIndex(versioned);
        configuration.AddIndex(new DailyIndex<object>(configuration, $"{_name}-daily"));
        await using var _ = await CreateIndexesAsync($"{_name}-v1", $"{_name}-v2", $"{_name}-daily-v1-2024.01.15");

        // Act
        var results = await configuration.GetIndexCompatibilityAsync(cancellationToken: TestCancellationToken);
        var specifiedResults = await configuration.GetIndexCompatibilityAsync([versioned], TestCancellationToken);

        // Assert
        Assert.Equal([$"{_name}-daily-v1-2024.01.15", $"{_name}-v1", $"{_name}-v2"], results.Select(r => r.Name).Where(n => n.StartsWith(_name)).Order(StringComparer.Ordinal));
        Assert.Equal([$"{_name}-v1", $"{_name}-v2"], specifiedResults.Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithNoPhysicalIndexes_ReturnsEmpty()
    {
        // Arrange
        using var plain = new Index<object>(_configuration, _name);
        using var versioned = new VersionedIndex<object>(_configuration, _name);

        // Act & Assert
        Assert.Empty(await plain.GetIndexCompatibilityAsync(TestCancellationToken));
        Assert.Empty(await versioned.GetIndexCompatibilityAsync(TestCancellationToken));
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WhenCanceled_ThrowsOperationCanceledException()
    {
        // Arrange
        using var index = new Index<object>(_configuration, _name);

        // Act & Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => index.GetIndexCompatibilityAsync(new CancellationToken(true)));
    }
}
