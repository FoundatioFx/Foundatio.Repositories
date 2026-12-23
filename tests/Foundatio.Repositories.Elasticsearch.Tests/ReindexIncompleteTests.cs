using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// A reindex must not move the alias or delete the old index while the new index may be missing documents.
/// </summary>
public sealed class ReindexIncompleteTests : ElasticRepositoryTestBase
{
    private const string Alias = "employees-raw";
    private const string OldIndex = "employees-raw-v1";
    private const string NewIndex = "employees-raw-v2";
    private static readonly DateTime LongAgo = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    private readonly ElasticReindexer _reindexer;

    public ReindexIncompleteTests(ITestOutputHelper output) : base(output)
    {
        _reindexer = new ElasticReindexer(_client, _serializer, _logger);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync(false);
        await CreateIndexAsync(OldIndex, d => d.Aliases(a => a.Add(Alias, _ => { })));
        await CreateIndexAsync(NewIndex);
    }

    [Fact]
    public async Task ReindexAsync_WhenADocumentIsRejected_ThrowsAndKeepsTheAlias()
    {
        // Arrange - unlike the other tests, use a client that doesn't buffer responses, as in production
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(_client.ElasticsearchClientSettings.NodePool));
        await _client.Indices.DeleteAsync(NewIndex, cancellationToken: TestCancellationToken);
        await _client.Indices.CreateAsync(NewIndex, d => d.Mappings(m => m.Properties(new Properties { ["name"] = new IntegerNumberProperty() })), TestCancellationToken);
        await AddAsync(OldIndex, new Doc("1", "not a number", LongAgo));

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => new ElasticReindexer(client, _serializer, _logger).ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Contains("1 document(s) could not be copied", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(OldIndex));
        Assert.Equal(1, await CountAsync($"{NewIndex}-error"));
    }

    [Fact]
    public async Task ReindexAsync_WhenRejectedDocumentsShareAnId_RecordsEachOfThem()
    {
        // Arrange - an error index created by an earlier version already holds a record for this id
        const string errorIndex = $"{NewIndex}-error";
        await _client.Indices.CreateAsync(errorIndex, d => d.Mappings(m => m.Dynamic(DynamicMapping.False)), TestCancellationToken);
        await _client.IndexAsync(new { Index = NewIndex, Id = "1", Found = true }, i => i.Index(errorIndex).Id("1"), TestCancellationToken);

        await _client.Indices.DeleteAsync(NewIndex, cancellationToken: TestCancellationToken);
        await _client.Indices.CreateAsync(NewIndex, d => d.Mappings(m => m.Properties(new Properties { ["name"] = new IntegerNumberProperty() })), TestCancellationToken);

        // These routings are stored in different shards, so the documents don't replace each other.
        await _client.Indices.DeleteAsync(OldIndex, cancellationToken: TestCancellationToken);
        await CreateIndexAsync(OldIndex, d => d.Aliases(a => a.Add(Alias, _ => { })).Settings(s => s.NumberOfShards(2).NumberOfReplicas(0)));
        await AddAsync(OldIndex, new Doc("1", "first", LongAgo), routing: "7");
        await AddAsync(OldIndex, new Doc("1", "second", LongAgo), routing: "1507");
        Assert.Equal(2, await CountAsync(OldIndex));

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Equal(3, await CountAsync(errorIndex));
        var response = await _client.SearchAsync<Dictionary<string, object>>(d => d.Indices(errorIndex), TestCancellationToken);
        var routings = response.Documents.Where(d => d.ContainsKey("routing")).Select(d => d["routing"]?.ToString()).Order();
        Assert.Equal(["1507", "7"], routings);
    }

    [Theory]
    [InlineData("updatedUtc")]
    [InlineData(null)]
    public async Task ReindexAsync_WhenTheNewIndexAlreadyHoldsNewerDocuments_CopiesTheOlderOnes(string? timestampField)
    {
        // Arrange - an interrupted reindex copies documents in no particular order, so the newest can arrive first
        var newest = new Doc(ObjectId.GenerateNewId(LongAgo.AddDays(1)).ToString(), "newest", LongAgo.AddDays(1));
        await AddAsync(OldIndex, new Doc(ObjectId.GenerateNewId(LongAgo).ToString(), "oldest", LongAgo));
        await AddAsync(OldIndex, newest);
        await AddAsync(NewIndex, newest);

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { TimestampField = timestampField });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.False(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldIndexHasUnrefreshedWrites_CopiesThem()
    {
        // Arrange
        await _client.Indices.DeleteAsync(OldIndex, cancellationToken: TestCancellationToken);
        await CreateIndexAsync(OldIndex, d => d.Aliases(a => a.Add(Alias, _ => { })).Settings(s => s.RefreshInterval(Duration.MinusOne)));
        await _client.IndexAsync(new Doc("1", "unrefreshed", LongAgo), i => i.Index(OldIndex), TestCancellationToken);

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));
    }

    [Theory]
    [InlineData("updatedUtc")]
    [InlineData(null)]
    public async Task ReindexAsync_WhenADocumentIsAddedDuringTheFirstPass_CopiesItBeforeMovingTheAlias(string? timestampField)
    {
        // Arrange - the client sets the time, so its clock can be behind and the write can arrive late
        var addedUtc = DateTime.UtcNow.AddMinutes(-1);
        await AddAsync(OldIndex, new Doc(ObjectId.GenerateNewId(LongAgo).ToString(), "existing", LongAgo));
        long? countBeforeAliasMoved = null;

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { TimestampField = timestampField }, OnFirstPassCompleted(
            () => AddAsync(OldIndex, new Doc(ObjectId.GenerateNewId(addedUtc).ToString(), "added", addedUtc)),
            async progress =>
            {
                if (progress is 91)
                    countBeforeAliasMoved = await CountAsync(NewIndex);
            }));

        // Assert
        Assert.Equal(2, countBeforeAliasMoved);
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.False(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheProgressCallbackFailsAfterTheAliasMoved_StillCopiesTheLastWrites()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is not 92)
                return;

            await AddAsync(OldIndex, new Doc("2", "accepted by the old index", DateTime.UtcNow));
            throw new InvalidOperationException("Progress could not be reported");
        });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenADocumentIsUpdatedAfterTheLastPass_KeepsTheOldIndex()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is 97)
                await AddAsync(OldIndex, new Doc("1", "updated", DateTime.UtcNow));
        });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Theory]
    [InlineData("noop")]
    [InlineData("delete")]
    public async Task ReindexAsync_WhenTheScriptDropsDocuments_CompletesAndKeepsTheOldIndex(string operation)
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "keep", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "drop", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { Script = $"if (ctx._source.name == 'drop') ctx.op = '{operation}'" });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Theory]
    [InlineData(NewIndex)]
    [InlineData("employees-raw-v3")]
    public async Task ReindexAsync_WhenTheAliasHasAlreadyMoved_DoesNotCopyAgain(string aliasedIndex)
    {
        // Arrange
        if (aliasedIndex is not NewIndex)
            await CreateIndexAsync(aliasedIndex);

        await AddAsync(OldIndex, new Doc("1", "old", LongAgo));
        await AddAsync(NewIndex, new Doc("1", "changed since", LongAgo));
        await _client.Indices.UpdateAliasesAsync(d => d.Actions(
            a => a.Remove(r => r.Alias(Alias).Index(OldIndex)),
            a => a.Add(r => r.Alias(Alias).Index(aliasedIndex))), TestCancellationToken);

        // Act & Assert - it is unknown whether the earlier reindex copied everything
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Act & Assert - the old index is only deleted after everything was copied
        await _client.Indices.DeleteAsync(OldIndex, cancellationToken: TestCancellationToken);
        await _reindexer.ReindexAsync(CreateWorkItem());

        Assert.Equal([aliasedIndex], await GetAliasedIndexesAsync());
        var document = await _client.GetAsync<Doc>("1", d => d.Index(NewIndex), TestCancellationToken);
        Assert.Equal("changed since", document.Source?.Name);
    }

    [Fact]
    public async Task ReindexAsync_WithAStartTimeAndAMovedAlias_CopiesTheChangesSince()
    {
        // Arrange
        await _client.Indices.UpdateAliasesAsync(d => d.Actions(
            a => a.Remove(r => r.Alias(Alias).Index(OldIndex)),
            a => a.Add(r => r.Alias(Alias).Index(NewIndex))), TestCancellationToken);
        await AddAsync(OldIndex, new Doc("1", "old", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "missed", LongAgo.AddDays(2)));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { StartUtc = LongAgo.AddDays(1) });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenAnEarlierReindexTaskStillRuns_CancelsIt()
    {
        // Arrange - throttled so that it would run for minutes
        for (int i = 0; i < 20; i++)
            await _client.IndexAsync(new Doc(i.ToString(), "existing", LongAgo), d => d.Index(OldIndex), TestCancellationToken);
        await _client.Indices.RefreshAsync(OldIndex, cancellationToken: TestCancellationToken);
        var earlier = await _client.ReindexAsync(d => d.Source(s => s.Indices(OldIndex).Size(1)).Dest(s => s.Index(NewIndex)).RequestsPerSecond(0.1f).WaitForCompletion(false), TestCancellationToken);
        Assert.NotNull(earlier.Task);

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());

        // Assert
        Assert.Equal(20, await CountAsync(NewIndex));
        var tasks = await _client.Tasks.ListAsync(d => d.Actions("*reindex"), TestCancellationToken);
        Assert.Empty(tasks.Nodes?.Values.SelectMany(n => n.Tasks.Keys) ?? []);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReindexAsync_WhenChangesCannotBeFound_OnlyMovesTheAliasIfNothingChanged(bool changeDuringFirstPass)
    {
        // Arrange - neither a timestamp field nor ObjectId ids
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        var workItem = CreateWorkItem() with { TimestampField = null };

        if (!changeDuringFirstPass)
        {
            // Act
            await _reindexer.ReindexAsync(workItem);

            // Assert
            Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
            Assert.False(await ExistsAsync(OldIndex));
            return;
        }

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(workItem,
            OnFirstPassCompleted(() => AddAsync(OldIndex, new Doc("1", "updated", LongAgo)))));

        // Assert
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(OldIndex));
    }

    [Theory]
    [InlineData("updatedUtc")]
    [InlineData(null)]
    public async Task ReindexAsync_WhenAnUpdateCannotBeFound_KeepsTheOldIndex(string? timestampField)
    {
        // Arrange - an update doesn't change the time in an ObjectId, a created date or a timestamp that a patch leaves alone
        string id = ObjectId.GenerateNewId(LongAgo).ToString();
        await AddAsync(OldIndex, new Doc(id, "existing", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { TimestampField = timestampField },
            OnFirstPassCompleted(() => AddAsync(OldIndex, new Doc(id, "updated", LongAgo))));

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheLockIsLost_KeepsTheAlias()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.ConfigureAsync();

        // Act
        await Assert.ThrowsAsync<LockException>(() => version2Index.ReindexAsync((_, _) => LoseReindexLockAsync()));

        // Assert
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        Assert.True(await ExistsAsync(version1Index.VersionedName));
    }

    [Fact]
    public async Task HandleItemAsync_WhenTheLockIsLost_KeepsTheAliasAndFailsTheWorkItem()
    {
        // Arrange - throttled so that the lock is lost while documents are being copied
        for (int i = 0; i < 20; i++)
            await _client.IndexAsync(new Doc(i.ToString(), "existing", LongAgo), d => d.Index(OldIndex), TestCancellationToken);

        var handlers = new WorkItemHandlers();
        handlers.Register<ReindexWorkItem>(new ReindexWorkItemHandler(_client, _serializer, _configuration.LockProvider, Log));
        var job = new WorkItemJob(_workItemQueue, _messageBus, handlers, Log);
        await _workItemQueue.EnqueueAsync(CreateWorkItem() with { ReindexBatchSize = 1, ReindexRequestsPerSecond = 10 });

        // Act
        var run = job.RunAsync(TestCancellationToken);
        while (!run.IsCompleted && await CountAsync(NewIndex) is 0)
            await Task.Delay(50, TestCancellationToken);
        await LoseReindexLockAsync();
        var result = await run;

        // Assert
        Assert.False(result.IsSuccess);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        Assert.Equal(0, (await _workItemQueue.GetQueueStatsAsync()).Completed);
    }

    [Fact]
    public async Task ConfigurationReindexAsync_WhenAnIndexFails_ReindexesTheOthersAndThrows()
    {
        // Arrange - the script of version 22 doesn't compile
        await new VersionedEmployeeIndex(_configuration, 1).ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var failingIndex = new VersionedEmployeeIndex(_configuration, 22);
        await failingIndex.ConfigureAsync();

        using var dailyIndex1 = new DailyEmployeeIndex(_configuration, 1);
        await new EmployeeRepository(dailyIndex1).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
        using var dailyIndex2 = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => dailyIndex2.DeleteAsync());
        int attempts = 0;

        // Act
        var ex = await Assert.ThrowsAsync<AggregateException>(() => _configuration.ReindexAsync([failingIndex, dailyIndex2], (_, message) =>
        {
            if (message is "Starting reindex...")
                attempts++;
            return Task.CompletedTask;
        }));

        // Assert
        Assert.Equal(failingIndex.VersionedName, Assert.IsType<ReindexIncompleteException>(Assert.Single(ex.InnerExceptions)).NewIndex);
        Assert.Equal(2, attempts);
        Assert.Equal(1, await failingIndex.GetCurrentVersionAsync());
        Assert.Equal(2, await dailyIndex2.GetCurrentVersionAsync());
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task DailyIndexReindexAsync_WhenAPartitionFails_CanBeRunAgain(int nextVersion)
    {
        // Arrange - the new partition for yesterday rejects every document
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        using var nextIndex = new DailyEmployeeIndex(_configuration, nextVersion) { DiscardIndexesOnReindex = false };
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        var today = DateTime.UtcNow;
        var yesterday = today.AddDays(-1);
        var version1Repository = new EmployeeRepository(version1Index);
        await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: yesterday), o => o.ImmediateConsistency());
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: today, name: "original"), o => o.ImmediateConsistency());

        string rejectingIndex = version2Index.GetVersionedIndex(yesterday);
        await _client.Indices.CreateAsync(rejectingIndex, d => d.Mappings(m => m.Properties(new Properties { ["id"] = new IntegerNumberProperty() })), TestCancellationToken);

        // Act & Assert - the other partition is still reindexed
        var ex = await Assert.ThrowsAsync<AggregateException>(() => version2Index.ReindexAsync());
        Assert.Equal(rejectingIndex, Assert.IsType<ReindexIncompleteException>(Assert.Single(ex.InnerExceptions)).NewIndex);

        // Act & Assert - running it again doesn't overwrite what changed in the partition that is already in use
        var version2Repository = new EmployeeRepository(version2Index);
        employee.Name = "changed since";
        await version2Repository.SaveAsync(employee, o => o.ImmediateConsistency().Cache(false).SkipVersionCheck());
        await _client.Indices.DeleteAsync(rejectingIndex, cancellationToken: TestCancellationToken);
        await nextIndex.ReindexAsync();

        Assert.Equal(2, await nextIndex.GetCurrentVersionAsync());
        Assert.Equal(1, await CountAsync(nextIndex.GetVersionedIndex(yesterday)));
        var document = await _client.GetAsync<Employee>(employee.Id, d => d.Index(version2Index.GetVersionedIndex(today)), TestCancellationToken);
        Assert.Equal("changed since", document.Source?.Name);

        // Act & Assert - every partition ends up on the newest version, and the index with the errors isn't a partition
        Assert.True(await ExistsAsync($"{rejectingIndex}-error"));
        await nextIndex.ReindexAsync();
        await nextIndex.MaintainAsync();

        Assert.Equal(nextVersion, await nextIndex.GetCurrentVersionAsync());
        string[] partitions = [nextIndex.GetVersionedIndex(yesterday), nextIndex.GetVersionedIndex(today)];
        Assert.Equal(partitions, (await GetAliasedIndexesAsync(nextIndex.Name)).Order());
    }

    [Fact]
    public async Task DailyIndexMaintainAsync_WhenTheOldPartitionWasKept_LeavesTheAliasesOnTheNewOne()
    {
        // Arrange
        var today = DateTime.UtcNow;
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: today), o => o.ImmediateConsistency());
        await version2Index.ReindexAsync();
        Assert.True(await ExistsAsync(version1Index.GetVersionedIndex(today)));

        // Act
        await version2Index.MaintainAsync();

        // Assert
        string newPartition = version2Index.GetVersionedIndex(today);
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync(version2Index.GetIndex(today))));
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync(version2Index.Name)));
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync($"{version2Index.Name}-last7days")));
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WithOutdatedDailyIndex_DoesNotQueueAReindex()
    {
        // Arrange
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());

        // Act
        await _configuration.ConfigureIndexesAsync([version2Index]);

        // Assert - a work item can't describe the partitions, so it would always fail
        Assert.Equal(0, (await _workItemQueue.GetQueueStatsAsync()).Enqueued);
    }

    private sealed record Doc(string Id, string Name, DateTime UpdatedUtc);

    private static ReindexWorkItem CreateWorkItem()
    {
        return new ReindexWorkItem { OldIndex = OldIndex, NewIndex = NewIndex, Alias = Alias, TimestampField = "updatedUtc", DeleteOld = true };
    }

    private static Func<int, string?, Task> OnFirstPassCompleted(Func<Task> action, Func<int, Task>? onProgress = null)
    {
        bool completed = false;
        return async (progress, message) =>
        {
            if (!completed && message?.Contains("Total: 1 Completed: 1") is true)
            {
                completed = true;
                await action();
            }

            if (onProgress is not null)
                await onProgress(progress);
        };
    }

    private Task LoseReindexLockAsync() => _cache.RemoveByPrefixAsync("lock:");

    private async Task CreateIndexAsync(string index, Action<CreateIndexRequestDescriptor>? configure = null)
    {
        var response = await _client.Indices.CreateAsync(index, d =>
        {
            d.Settings(s => s.NumberOfShards(1).NumberOfReplicas(0));
            d.Mappings(m => m.Properties(new Properties { ["id"] = new KeywordProperty() }));
            configure?.Invoke(d);
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse);
    }

    private async Task AddAsync(string index, Doc document, string? routing = null)
    {
        var response = await _client.IndexAsync(document, d =>
        {
            d.Index(index).Refresh(Refresh.True);
            if (routing is not null)
                d.Routing(routing);
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse);
    }

    private async Task<long> CountAsync(string index)
    {
        await _client.Indices.RefreshAsync(index, cancellationToken: TestCancellationToken);
        var response = await _client.CountAsync<object>(d => d.Indices(index), TestCancellationToken);
        Assert.True(response.IsValidResponse);
        return response.Count;
    }

    private async Task<bool> ExistsAsync(string index) => (await _client.Indices.ExistsAsync(index, TestCancellationToken)).Exists;

    private async Task<IEnumerable<string>> GetAliasedIndexesAsync(string alias = Alias)
    {
        var response = await _client.Indices.GetAliasAsync(d => d.Name(alias), TestCancellationToken);
        Assert.True(response.IsValidResponse);
#if ELASTICSEARCH9
        return response.Aliases!.Keys;
#else
        return response.Values!.Keys;
#endif
    }
}
