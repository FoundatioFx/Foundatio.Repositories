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
        await CreateIndexAsync($"copy1-{_name}", _name, $"{_name}{partition}", $"{_name}-v1{partition}");
        await CreateIndexAsync($"copy2-{_name}", _name, $"{_name}{partition}", $"{_name}-v1{partition}");
        var index = (VersionedIndex)CreateIndex(configuration, kind, 2);
        var aliases = await GetAliasesAsync();

        // Act
        var ex = await Assert.ThrowsAnyAsync<RepositoryException>(() => index.ReindexAsync());

        // Assert
        Assert.Contains($"copy1-{_name}", ex.Message);
        Assert.Contains($"copy2-{_name}", ex.Message);
        var newAliases = await GetAliasesAsync();
        Assert.All(aliases, i => Assert.Equal(i.Value, newAliases[i.Key]));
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
        await CreateIndexAsync($"copy1-{_name}", $"{_name}-v1-2024.01.15");
        await CreateIndexAsync($"copy2-{_name}", $"{_name}-v1-2024.01.15");

        // Act
        await new DailyIndex(configuration, _name) { MaxIndexAge = TimeSpan.FromDays(1) }.MaintainAsync();

        // Assert
        Assert.Equal([$"copy1-{_name}", $"copy2-{_name}"], (await GetAliasesAsync()).Keys);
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
        await CreateIndexAsync($"copy1-{_name}", originalName);
        await CreateIndexAsync($"copy2-{_name}", originalName);

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => CreateIndex(configuration, kind, 1).DeleteAsync());

        // Assert
        Assert.Contains($"copy1-{_name}", ex.Message);
        Assert.Contains($"copy2-{_name}", ex.Message);
        Assert.Equal(2, (await GetAliasesAsync()).Count);
    }

    [Fact]
    public async Task DeleteAsync_WhenTheNameIsAnAliasOfAnotherConfiguredIndex_ThrowsAndDeletesNothing()
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        configuration.AddIndex(new DailyIndex(configuration, _name));
        var view = new Index(configuration, $"{_name}-today");
        configuration.AddIndex(view);
        await CreateIndexAsync($"{_name}-v1-2024.01.15", _name, view.Name);
        string renamedIndex = await RunUpgradeAssistantAsync($"{_name}-v1-2024.01.15");

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => view.DeleteAsync());

        // Assert
        Assert.Contains($"{view.Name} is an alias of {renamedIndex}, which belongs to the configured index {_name}.", ex.Message);
        Assert.Equal([renamedIndex], (await GetAliasesAsync()).Keys);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(1, false)]
    [InlineData(2, true)]
    [InlineData(2, false)]
    public async Task DeleteIndexesAsync_WhenAnIndexIsAViewOverAnother_DeletesTheIndexesOfTheOwner(int partitions, bool isOwnerFirst)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        var firstAttempt = new TaskCompletionSource();
        async Task DeleteFirst(Func<Task> deleteAsync)
        {
            try
            {
                await deleteAsync();
            }
            finally
            {
                firstAttempt.TrySetResult();
            }
        }

        async Task DeleteSecond(Func<Task> deleteAsync)
        {
            await firstAttempt.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);
            await deleteAsync();
        }

        var owner = new OrderedDailyIndex(configuration, _name, isOwnerFirst ? DeleteFirst : DeleteSecond);
        var view = new OrderedIndex(configuration, $"{_name}-recent", isOwnerFirst ? DeleteSecond : DeleteFirst);
        configuration.AddIndex(view);
        configuration.AddIndex(owner);
        for (int i = 1; i <= partitions; i++)
            await CreateIndexAsync($"{_name}-v1-2024.01.0{i}", _name, view.Name);

        // Act
        await configuration.DeleteIndexesAsync([view, owner]);

        // Assert
        Assert.Empty(await GetAliasesAsync());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task DeleteIndexesAsync_WhenTheOwnerOfAViewIsNotIncluded_ThrowsAndDeletesNothing(int partitions)
    {
        // Arrange
        await using var _ = DeleteIndexesOnDispose();
        using var configuration = CreateConfiguration();
        configuration.AddIndex(new DailyIndex(configuration, _name));
        var view = new Index(configuration, $"{_name}-recent");
        configuration.AddIndex(view);
        for (int i = 1; i <= partitions; i++)
            await CreateIndexAsync($"{_name}-v1-2024.01.0{i}", _name, view.Name);

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.DeleteIndexesAsync([view]));

        // Assert
        Assert.Equal(partitions, (await GetAliasesAsync()).Count);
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

    /// <summary>
    /// Sends the requests of Kibana 8.19 and 9.5 (reindex_service.ts) and returns the name of the new index.
    /// </summary>
    private async Task<string> RunUpgradeAssistantAsync(string index)
    {
        string newIndex = $"reindexed-v9-{index}";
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

    private sealed class OrderedDailyIndex(IElasticConfiguration configuration, string name, Func<Func<Task>, Task> runInOrder) : DailyIndex(configuration, name)
    {
        public override Task DeleteAsync() => runInOrder(base.DeleteAsync);
    }

    private sealed class OrderedIndex(IElasticConfiguration configuration, string name, Func<Func<Task>, Task> runInOrder) : Index(configuration, name)
    {
        public override Task DeleteAsync() => runInOrder(base.DeleteAsync);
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
