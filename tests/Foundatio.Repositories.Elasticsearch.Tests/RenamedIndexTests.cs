using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Xunit;
using HttpMethod = Elastic.Transport.HttpMethod;
using Index = Foundatio.Repositories.Elasticsearch.Configuration.Index;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Elastic's Upgrade Assistant replaces an index with a copy named "reindexed-v9-{name}" and turns the original name into an alias.
/// </summary>
public sealed class RenamedIndexTests : ElasticRepositoryTestBase
{
    private readonly string _name = $"renamed-{Guid.NewGuid():N}";

    public RenamedIndexTests(ITestOutputHelper output) : base(output) { }

    public enum IndexKind { Plain, Versioned, CustomFields, Daily, Monthly }

    [Theory]
    [InlineData(IndexKind.Versioned, true)]
    [InlineData(IndexKind.Versioned, false)]
    [InlineData(IndexKind.CustomFields, true)]
    [InlineData(IndexKind.Daily, true)]
    [InlineData(IndexKind.Daily, false)]
    [InlineData(IndexKind.Monthly, true)]
    public async Task ReindexAsync_WithRenamedIndex_MovesDocumentsAndAliases(IndexKind kind, bool discardOldIndex)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        DateTime[] dates = kind is IndexKind.Daily or IndexKind.Monthly ? [new(2024, 1, 15), new(2024, 2, 15)] : [default];
        string[] partitions = dates.Select(d => GetPartition(kind, d)).ToArray();
        var oldIndex = CreateIndex(configuration, kind, 1);
        for (int i = 0; i < dates.Length; i++)
        {
            await oldIndex.EnsureIndexAsync(dates[i]);
            await AddDocumentsAsync($"{_name}{partitions[i]}", 3);
        }

        var aliases = await GetAliasesAsync();
        string renamedIndex = await RunUpgradeAssistantAsync($"{_name}-v1{partitions[0]}");
        var newIndex = CreateIndex(configuration, kind, 2);
        ((VersionedIndex)newIndex).DiscardIndexesOnReindex = discardOldIndex;
        await newIndex.ConfigureAsync();
        Assert.Equal(1, await ((VersionedIndex)newIndex).GetCurrentVersionAsync());

        // Act
        await newIndex.ReindexAsync();
        await newIndex.MaintainAsync();

        // Assert
        Assert.Equal(2, await ((VersionedIndex)newIndex).GetCurrentVersionAsync());
        var newAliases = await GetAliasesAsync();
        foreach (string partition in partitions)
        {
            Assert.Equal(aliases[$"{_name}-v1{partition}"], newAliases[$"{_name}-v2{partition}"]);
            Assert.Equal(3, await CountAsync($"{_name}{partition}"));
        }

        if (discardOldIndex)
            Assert.Equal(partitions.Select(p => $"{_name}-v2{p}"), newAliases.Keys);
        else
            Assert.Equal([$"{_name}-v1{partitions[0]}"], newAliases[renamedIndex]);
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    public async Task ReindexAsync_WhenTheNewIndexWasAlsoRenamed_MovesDocumentsAndAliases(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var date = new DateTime(2024, 1, 15);
        string partition = GetPartition(kind, date);
        await CreateIndex(configuration, kind, 1).EnsureIndexAsync(date);
        await AddDocumentsAsync($"{_name}{partition}", 3);
        var index = CreateIndex(configuration, kind, 2);
        await CreateIndexAsync($"{_name}-v2{partition}");
        await RunUpgradeAssistantAsync($"{_name}-v1{partition}");
        string newIndex = await RunUpgradeAssistantAsync($"{_name}-v2{partition}");

        // Act
        await index.ReindexAsync();

        // Assert
        var aliases = Assert.Single(await GetAliasesAsync());
        Assert.Equal(newIndex, aliases.Key);
        string[] expected = [_name, $"{_name}{partition}", $"{_name}-v2{partition}"];
        Assert.Equal(expected.Distinct(), aliases.Value);
        Assert.Equal(3, await CountAsync(_name));
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    public async Task ReindexAsync_WhenTheOriginalNameIsAnAliasOfSeveralIndexes_ThrowsAndChangesNothing(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        await CreateIndexAsync($"reindexed-v9-{_name}-v1{partition}", _name, $"{_name}{partition}", $"{_name}-v1{partition}");
        await CreateIndexAsync($"reindexed-v10-{_name}-v1{partition}", _name, $"{_name}{partition}", $"{_name}-v1{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);
        var aliases = await GetAliasesAsync();

        // Act
        var ex = await Assert.ThrowsAnyAsync<RepositoryException>(() => index.ReindexAsync());

        // Assert
        Assert.Contains($"reindexed-v9-{_name}-v1{partition}", ex.Message);
        Assert.Contains($"reindexed-v10-{_name}-v1{partition}", ex.Message);
        var newAliases = await GetAliasesAsync();
        Assert.All(aliases, i => Assert.Equal(i.Value, newAliases[i.Key]));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldNameIsAnAliasOfAnotherIndex_CopiesTheAliasAndKeepsThatIndex()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        string otherIndex = $"people-{_name}";
        await CreateIndexAsync(otherIndex);
        await CreateIndexAsync($"{_name}-v2");
        await AddDocumentsAsync(otherIndex, 2);
        await SendAsync(HttpMethod.PUT, $"/{otherIndex}/_doc/employee?refresh=true", """{ "kind": "employee" }""");
        await SendAsync(HttpMethod.PUT, $"/{otherIndex}/_alias/{_name}-v1", """{ "filter": { "exists": { "field": "kind" } } }""");
        var reindexer = new ElasticReindexer(_client, _configuration.Serializer, _logger);

        // Act
        await reindexer.ReindexAsync(new ReindexWorkItem { OldIndex = $"{_name}-v1", NewIndex = $"{_name}-v2", Alias = _name, DeleteOld = true });

        // Assert
        Assert.Equal(1, await CountAsync($"{_name}-v2"));
        Assert.Equal(3, await CountAsync(otherIndex));
        Assert.Equal([$"{_name}-v1"], (await GetAliasesAsync())[otherIndex]);
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    [InlineData(IndexKind.Monthly)]
    public async Task ReindexAsync_WhenTheRenamedIndexLostItsOriginalName_ThrowsAndChangesNothing(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        await CreateIndexAsync($"reindexed-v9-{_name}-v1{partition}", _name, $"{_name}{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);
        await index.ConfigureAsync();
        var aliases = await GetAliasesAsync();

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => index.ReindexAsync());
        await Record.ExceptionAsync(() => configuration.ReindexAsync([index]));

        // Assert
        Assert.Contains($"{_name}-v", ex.Message);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Error && l.Exception?.Message == ex.Message);
        Assert.Equal(-1, await index.GetCurrentVersionAsync());
        Assert.Equal(aliases, await GetAliasesAsync());
    }

    [Theory]
    [InlineData(IndexKind.Daily, 1)]
    [InlineData(IndexKind.Daily, 2)]
    [InlineData(IndexKind.Monthly, 2)]
    public async Task ReindexAsync_WhenOnePartitionLostItsOriginalName_ThrowsAndChangesNothing(IndexKind kind, int otherVersion)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        string otherPartition = GetPartition(kind, new DateTime(2024, 2, 15));
        string renamedIndex = $"reindexed-v9-{_name}-v1{partition}";
        await CreateIndexAsync(renamedIndex, _name, $"{_name}{partition}");
        await CreateIndexAsync($"{_name}-v{otherVersion}{otherPartition}", _name, $"{_name}{otherPartition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);
        var aliases = await GetAliasesAsync();

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => index.ReindexAsync());
        await Record.ExceptionAsync(() => configuration.ReindexAsync([index]));

        // Assert
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains(renamedIndex));
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Error && l.Exception?.Message == ex.Message);
        Assert.Equal(aliases, await GetAliasesAsync());
    }

    [Fact]
    public async Task ReindexAsync_WhenAnExpiredPartitionLostItsOriginalName_ReindexesTheOthers()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(IndexKind.Daily, DateTime.UtcNow);
        await CreateIndexAsync($"reindexed-v9-{_name}-v1-2024.01.15", _name, $"{_name}-2024.01.15");
        await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}");

        // Act
        await new DailyIndex(configuration, _name, 2) { MaxIndexAge = TimeSpan.FromDays(30) }.ReindexAsync();

        // Assert
        Assert.Equal([$"reindexed-v9-{_name}-v1-2024.01.15", $"{_name}-v2{partition}"], (await GetAliasesAsync()).Keys);
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    public async Task ReindexAsync_WhenAnUnversionedIndexSharesTheAlias_LeavesItAlone(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        await CreateIndexAsync($"archive-{_name}", _name);
        await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);
        await index.ConfigureAsync();

        // Act
        await index.ReindexAsync();

        // Assert
        var aliases = await GetAliasesAsync();
        Assert.Equal([$"archive-{_name}", $"{_name}-v2{partition}"], aliases.Keys);
        Assert.Equal([_name], aliases[$"archive-{_name}"]);
    }

    [Theory]
    [InlineData(IndexKind.Daily, "-9999.12.31")]
    [InlineData(IndexKind.Monthly, "-9999.12")]
    public async Task ReindexAsync_WhenEarlierVersionsAddedAliasesToAnotherIndex_LeavesItAlone(IndexKind kind, string undatedSuffix)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        string otherIndex = $"{_name}-video-v1-2024.01.15";
        await CreateIndexAsync(otherIndex, _name, $"{_name}{undatedSuffix}");
        await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);

        // Act
        await index.ReindexAsync();

        // Assert
        Assert.Equal(2, await index.GetCurrentVersionAsync());
        var aliases = await GetAliasesAsync();
        Assert.Equal([$"{_name}-v2{partition}", otherIndex], aliases.Keys);
        Assert.Equal([_name, $"{_name}{undatedSuffix}"], aliases[otherIndex]);
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    public async Task ReindexAsync_WhenTheVersionIsUnknownButNoOlderVersionExists_ChangesNothing(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        await CreateIndexAsync($"{_name}-restored", _name, $"{_name}{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 1);
        await configuration.ConfigureIndexesAsync([index], false);
        var aliases = await GetAliasesAsync();

        // Act
        await index.ReindexAsync();

        // Assert
        Assert.Equal(aliases, await GetAliasesAsync());
    }

    [Theory]
    [InlineData(IndexKind.Daily)]
    [InlineData(IndexKind.Monthly)]
    public async Task MaintainAsync_WithRenamedPartitions_AppliesRetentionToOwnPartitions(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var index = (DailyIndex)CreateIndex(configuration, kind, 1);
        index.MaxIndexAge = TimeSpan.FromDays(60);
        index.AddAlias($"{_name}-recent", TimeSpan.FromDays(1));
        configuration.AddIndex(index);
        configuration.AddIndex(new DailyIndex(configuration, $"{_name}-v2"));

        DateTime[] dates = [DateTime.UtcNow, DateTime.UtcNow.AddDays(-40), new(2024, 1, 15)];
        string[] partitions = dates.Select(d => GetPartition(kind, d)).ToArray();
        foreach (string partition in partitions)
        {
            await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}", $"{_name}-recent");
            await RunUpgradeAssistantAsync($"{_name}-v1{partition}");
        }

        await CreateIndexAsync($"{_name}-v2-v1-2024.01.15", $"{_name}-v2", $"{_name}-v2-2024.01.15");
        string otherIndex = await RunUpgradeAssistantAsync($"{_name}-v2-v1-2024.01.15");
        string expiredCacheKey = $"alias:{_name}{partitions[2]}";
        await _cache.SetAsync(expiredCacheKey, "cached");

        // Act
        await index.MaintainAsync();

        // Assert
        var aliases = await GetAliasesAsync();
        Assert.Equal([_name, $"{_name}{partitions[0]}", $"{_name}-recent", $"{_name}-v1{partitions[0]}"], aliases[$"reindexed-v9-{_name}-v1{partitions[0]}"]);
        Assert.Equal([_name, $"{_name}{partitions[1]}", $"{_name}-v1{partitions[1]}"], aliases[$"reindexed-v9-{_name}-v1{partitions[1]}"]);
        Assert.Equal([$"{_name}-v2", $"{_name}-v2-2024.01.15", $"{_name}-v2-v1-2024.01.15"], aliases[otherIndex]);
        Assert.Equal(3, aliases.Count);
        Assert.False(await _cache.ExistsAsync(expiredCacheKey));
    }

    [Fact]
    public async Task MaintainAsync_WhenAnExpiredPartitionNameIsAnAliasOfSeveralIndexes_KeepsThem()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string[] copies = [$"reindexed-v10-{_name}-v1-2024.01.15", $"reindexed-v9-{_name}-v1-2024.01.15"];
        await CreateIndexAsync(copies[0], $"{_name}-v1-2024.01.15");
        await CreateIndexAsync(copies[1], $"{_name}-v1-2024.01.15");

        // Act
        await new DailyIndex(configuration, _name) { MaxIndexAge = TimeSpan.FromDays(1) }.MaintainAsync();

        // Assert
        Assert.Equal(copies, (await GetAliasesAsync()).Keys);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Error && l.Exception?.Message.Contains("alias of several indexes") is true);
    }

    [Theory]
    [InlineData(IndexKind.Daily, false)]
    [InlineData(IndexKind.Daily, true)]
    [InlineData(IndexKind.Monthly, false)]
    [InlineData(IndexKind.Monthly, true)]
    public async Task MaintainAsync_WhenAPartitionHasTheNameOfAnExpiredOneAsAlias_KeepsIt(IndexKind kind, bool isRenamed)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = $"{_name}-v1{GetPartition(kind, DateTime.UtcNow)}";
        await CreateIndexAsync(partition, $"{_name}-v1{GetPartition(kind, new DateTime(2024, 1, 15))}");
        if (isRenamed)
            partition = await RunUpgradeAssistantAsync(partition);

        var index = (DailyIndex)CreateIndex(configuration, kind, 1);
        index.MaxIndexAge = TimeSpan.FromDays(1);

        // Act
        await index.MaintainAsync();

        // Assert
        Assert.Equal([partition], (await GetAliasesAsync()).Keys);
    }

    [Theory]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.Daily)]
    public async Task MaintainAsync_WhenARenamedIndexHasNoAlias_AddsIt(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string partition = GetPartition(kind, new DateTime(2024, 1, 15));
        await CreateIndexAsync($"{_name}-v1{partition}");
        string renamedIndex = await RunUpgradeAssistantAsync($"{_name}-v1{partition}");

        // Act
        await CreateIndex(configuration, kind, 2).MaintainAsync();

        // Assert
        string[] expected = [_name, $"{_name}{partition}", $"{_name}-v1{partition}"];
        Assert.Equal(expected.Distinct(), (await GetAliasesAsync())[renamedIndex]);
    }

    [Theory]
    [InlineData(IndexKind.Plain)]
    [InlineData(IndexKind.Versioned)]
    [InlineData(IndexKind.CustomFields)]
    [InlineData(IndexKind.Daily)]
    [InlineData(IndexKind.Monthly)]
    public async Task DeleteAsync_WithRenamedIndex_DeletesIt(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var index = CreateIndex(configuration, kind, 1);
        await index.EnsureIndexAsync(new DateTime(2024, 1, 15));
        await RunUpgradeAssistantAsync(Assert.Single((await GetAliasesAsync()).Keys));

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Theory]
    [InlineData(IndexKind.Plain)]
    [InlineData(IndexKind.Versioned)]
    public async Task DeleteAsync_WhenTheNameIsAnAliasOfSeveralIndexes_ThrowsAndDeletesNothing(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string originalName = kind is IndexKind.Plain ? _name : $"{_name}-v1";
        await CreateIndexAsync($"reindexed-v9-{originalName}", originalName);
        await CreateIndexAsync($"copy-{_name}", originalName);

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => CreateIndex(configuration, kind, 1).DeleteAsync());

        // Assert
        Assert.Contains($"reindexed-v9-{originalName}", ex.Message);
        Assert.Contains($"copy-{_name}", ex.Message);
        Assert.Equal(2, (await GetAliasesAsync()).Count);
    }

    [Theory]
    [InlineData(IndexKind.Plain, "people")]
    [InlineData(IndexKind.Plain, "people-{0}")]
    [InlineData(IndexKind.Plain, "reindexed-v9-people-{0}")]
    [InlineData(IndexKind.Plain, "reindexed-v9-{0}-v1-2024.01.15")]
    [InlineData(IndexKind.Versioned, "people-{0}")]
    public async Task DeleteAsync_WhenTheNameIsAnAliasOfAnIndexThatIsNotARenamedCopy_DeletesNothing(IndexKind kind, string nameFormat)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string originalName = kind is IndexKind.Plain ? _name : $"{_name}-v1";
        string otherIndex = String.Format(nameFormat, originalName).Replace("people", $"people-{_name[^8..]}");
        await using var __ = new AsyncDisposableAction(() => DeleteWildcardIndicesAsync(otherIndex));
        await CreateIndexAsync(otherIndex, originalName);

        // Act
        await CreateIndex(configuration, kind, 1).DeleteAsync();

        // Assert
        await SendAsync(HttpMethod.GET, $"/{otherIndex}");
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains(otherIndex));
    }

    [Theory]
    [InlineData(IndexKind.Versioned, 1, true)]
    [InlineData(IndexKind.Daily, 1, false)]
    [InlineData(IndexKind.Daily, 2, false)]
    [InlineData(IndexKind.Daily, 2, true)]
    public async Task DeleteIndexesAsync_WhenAnIndexIsAViewOverAnother_DeletesTheIndexesOfTheOwner(IndexKind kind, int partitions, bool isRenamed)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var owner = CreateIndex(configuration, kind, 1);
        var view = new Index(configuration, $"{_name}-recent");
        configuration.AddIndex(owner);
        configuration.AddIndex(view);
        await CreatePartitionsAsync(kind, partitions, isRenamed, view.Name);

        // Act
        await configuration.DeleteIndexesAsync([owner, view]);

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public async Task DeleteIndexesAsync_WhenTheOwnerOfAViewIsNotIncluded_DeletesNothing(int partitions, bool isRenamed)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var view = new Index(configuration, $"{_name}-recent");
        configuration.AddIndex(view);
        await CreatePartitionsAsync(IndexKind.Daily, partitions, isRenamed, view.Name);

        // Act
        await configuration.DeleteIndexesAsync([view]);

        // Assert
        Assert.Equal(partitions, (await GetAliasesAsync()).Count);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains(view.Name));
    }

    [Theory]
    [InlineData(IndexKind.Plain)]
    [InlineData(IndexKind.Versioned)]
    public async Task DeleteAsync_WithDotPrefixedIndexRenamedTwice_DeletesIt(IndexKind kind)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string name = $".{_name}";
        Index index = kind is IndexKind.Plain ? new Index(configuration, name) : new VersionedIndex(configuration, name);
        await index.ConfigureAsync();
        string renamedIndex = await RunUpgradeAssistantAsync(Assert.Single((await GetAliasesAsync()).Keys));
        renamedIndex = await RunUpgradeAssistantAsync(renamedIndex, 10);
        Assert.StartsWith($".reindexed-v10-{_name}", renamedIndex);

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Theory]
    [InlineData("reindex")]
    [InlineData("maintain")]
    [InlineData("delete")]
    public async Task DailyIndex_WhenAnotherIndexHasTheNameOfAPartitionAsAlias_LeavesItAlone(string operation)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        string otherIndex = $"audit-{_name}";
        string partition = GetPartition(IndexKind.Daily, DateTime.UtcNow);
        await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}");
        await CreateIndexAsync(otherIndex, $"{_name}-v1-2024.01.15");
        var index = new DailyIndex(configuration, _name, 2) { MaxIndexAge = operation is "maintain" ? TimeSpan.FromDays(30) : null };

        // Act
        await (operation switch
        {
            "reindex" => index.ReindexAsync(),
            "maintain" => index.MaintainAsync(),
            _ => index.DeleteAsync()
        });

        // Assert
        Assert.Equal([$"{_name}-v1-2024.01.15"], (await GetAliasesAsync())[otherIndex]);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains(otherIndex));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MaintainAsync_WhenAnExpiredRenamedPartitionHasAView_DeletesIt(bool isAfterStartup)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var index = new DailyIndex(configuration, _name) { MaxIndexAge = TimeSpan.FromDays(30) };
        configuration.AddIndex(index);
        configuration.AddIndex(new Index(configuration, $"{_name}-2024"));
        await CreatePartitionsAsync(IndexKind.Daily, 1, true, $"{_name}-2024");

        // Act
        if (isAfterStartup)
            await index.MaintainAsync(includeOptionalTasks: false); // Removes the alias of the expired partition.

        await index.MaintainAsync();

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Fact]
    public async Task DeleteAsync_WhenAnotherIndexIsNamedLikeAnAliasOfAPartition_DeletesThePartition()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var index = new DailyIndex(configuration, _name);
        configuration.AddIndex(index);
        configuration.AddIndex(new Index(configuration, $"{_name}-today"));
        await CreateIndexAsync($"{_name}-v1-2024.01.15", _name, $"{_name}-today");

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Fact]
    public async Task DeleteAsync_WhenThePartitionsCannotBeListed_Throws()
    {
        // Arrange
        using var configuration = new UnreachableElasticConfiguration();

        // Act & Assert
        await Assert.ThrowsAsync<RepositoryException>(() => new DailyIndex(configuration, _name).DeleteAsync());
    }

    [Fact]
    public async Task GetLatestIndexMapping_WithRenamedPartition_ReturnsItsMapping()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        await CreateIndexAsync($"{_name}-v1-2024.01.14");
        await CreateIndexAsync($"{_name}-v1-2024.01.15");
        var response = await _client.Indices.PutMappingAsync<object>(m => m.Indices($"{_name}-v1-2024.01.15").Properties(p => p.Keyword("message")), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        await RunUpgradeAssistantAsync($"{_name}-v1-2024.01.15");

        // Act
        var mapping = new MappedDailyIndex(configuration, _name).GetLatestMapping();

        // Assert
        Assert.IsType<KeywordProperty>(mapping?.Properties?["message"]);
    }

    [Fact]
    public async Task ConfigureAsync_WithRenamedIndex_DoesNotReportExistingAnalyzersAsNew()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var index = new AnalyzedIndex(configuration, _name);
        await index.ConfigureAsync();
        await RunUpgradeAssistantAsync(_name);

        // Act
        await index.ConfigureAsync();

        // Assert
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel >= Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains("Adding new"));
    }

    private MyAppElasticConfiguration CreateConfiguration() => new(_workItemQueue, _cache, _messageBus, Log);

    private Index CreateIndex(IElasticConfiguration configuration, IndexKind kind, int version) => kind switch
    {
        IndexKind.Plain => new Index(configuration, _name),
        IndexKind.Versioned => new VersionedIndex(configuration, _name, version),
        IndexKind.CustomFields when version is 1 => new CustomFieldDefinitionIndex(configuration, _name, 0),
        IndexKind.CustomFields => new VersionedIndex<CustomFieldDefinition>(configuration, _name, version),
        IndexKind.Daily => new DailyIndex(configuration, _name, version),
        IndexKind.Monthly => new MonthlyIndex(configuration, _name, version),
        _ => throw new ArgumentOutOfRangeException(nameof(kind))
    };

    private static string GetPartition(IndexKind kind, DateTime date) => kind switch
    {
        IndexKind.Daily => $"-{date:yyyy.MM.dd}",
        IndexKind.Monthly => $"-{date:yyyy.MM}",
        _ => ""
    };

    private async Task CreatePartitionsAsync(IndexKind kind, int count, bool isRenamed, string view)
    {
        for (int i = 1; i <= count; i++)
        {
            string partition = GetPartition(kind, new DateTime(2024, 1, i));
            await CreateIndexAsync($"{_name}-v1{partition}", _name, $"{_name}{partition}", view);
            if (isRenamed)
                await RunUpgradeAssistantAsync($"{_name}-v1{partition}");
        }
    }

    /// <summary>
    /// Sends the requests of Kibana 8.19 and 9.5 (reindex_service.ts) and returns the name of the new index.
    /// </summary>
    private async Task<string> RunUpgradeAssistantAsync(string index, int major = 9)
    {
        string dot = index.StartsWith('.') ? "." : "";
        string newIndex = $"{dot}reindexed-v{major}-{index[dot.Length..].Replace($"reindexed-v{major - 1}-", "")}";
        await SendAsync(HttpMethod.PUT, $"/{index}/_settings", """{ "blocks": { "write": true } }""");
        await SendAsync(HttpMethod.POST, $"/_create_from/{index}/{newIndex}", """{ "settings_override": { "index.number_of_replicas": 0, "index.refresh_interval": -1 } }""");
        await SendAsync(HttpMethod.POST, "/_reindex?refresh=true&wait_for_completion=true", $$"""{ "source": { "index": "{{index}}" }, "dest": { "index": "{{newIndex}}" } }""");
        await SendAsync(HttpMethod.PUT, $"/{newIndex}/_settings", """{ "index.refresh_interval": null }""");

        var aliases = (await SendAsync(HttpMethod.GET, $"/{index}/_alias"))[index]!["aliases"]!.AsObject().Select(a => a.Key);
        string[] actions = [
            .. aliases.Append(index).Select(alias => $$"""{ "add": { "index": "{{newIndex}}", "alias": "{{alias}}" } }"""),
            $$"""{ "remove_index": { "index": "{{index}}" } }"""
        ];
        await SendAsync(HttpMethod.POST, "/_aliases", $$"""{ "actions": [{{String.Join(",", actions)}}] }""");
        return newIndex;
    }

    private async Task<JsonNode> SendAsync(HttpMethod method, string path, string? body = null)
    {
        var response = await _client.Transport.RequestAsync<StringResponse>(method, path, body is null ? null : PostData.String(body), TestCancellationToken);
        Assert.True(response.ApiCallDetails.HasSuccessfulStatusCode, response.ApiCallDetails.DebugInformation);
        return JsonNode.Parse(response.Body)!;
    }

    private Task CreateIndexAsync(string index, params string[] aliases)
    {
        return SendAsync(HttpMethod.PUT, $"/{index}", $$"""{ "aliases": { {{String.Join(",", aliases.Distinct().Select(a => $"\"{a}\": {{}}"))}} } }""");
    }

    private async Task AddDocumentsAsync(string index, int count)
    {
        for (int i = 0; i < count; i++)
        {
            string id = ObjectId.GenerateNewId().ToString();
            await SendAsync(HttpMethod.PUT, $"/{index}/_doc/{id}?refresh=true", $$"""{ "id": "{{id}}", "updatedUtc": "2024-01-15T00:00:00Z" }""");
        }
    }

    private async Task<long> CountAsync(string index)
    {
        await SendAsync(HttpMethod.POST, $"/{index}/_refresh");
        return (long)(await SendAsync(HttpMethod.GET, $"/{index}/_count"))["count"]!;
    }

    /// <summary>The aliases of each index that belongs to this test, both sorted by name.</summary>
    private async Task<SortedDictionary<string, string[]>> GetAliasesAsync()
    {
        var indexes = (await SendAsync(HttpMethod.GET, $"/*{_name}*/_alias")).AsObject();
        return new SortedDictionary<string, string[]>(indexes.ToDictionary(i => i.Key, i => i.Value!["aliases"]!.AsObject().Select(a => a.Key).Order(StringComparer.Ordinal).ToArray()), StringComparer.Ordinal);
    }

    private AsyncDisposableAction DeleteIndexesOnDispose() => new(() => DeleteWildcardIndicesAsync($"*{_name}*"));

    private sealed class MappedDailyIndex(IElasticConfiguration configuration, string name) : DailyIndex(configuration, name)
    {
        public TypeMapping? GetLatestMapping() => GetLatestIndexMapping();
    }

    private sealed class AnalyzedIndex(IElasticConfiguration configuration, string name) : Index(configuration, name)
    {
        public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
        {
            base.ConfigureIndex(idx);
            idx.Settings(s => s.NumberOfReplicas(0).Analysis(a => a.Analyzers(an => an.Custom("lowercase", c => c.Tokenizer("keyword").Filter("lowercase")))));
        }
    }

    private sealed class UnreachableElasticConfiguration : ElasticConfiguration
    {
        protected override NodePool CreateConnectionPool() => new SingleNodePool(new Uri("http://127.0.0.1:1"));
    }
}
