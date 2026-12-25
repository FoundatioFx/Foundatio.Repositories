#pragma warning disable xUnit1051
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>Findings of the review of PR 357 at e6ac1be. Every test states the expected behavior and fails there.</summary>
public sealed class QueryWriteReviewTests : ElasticRepositoryTestBase
{
    public QueryWriteReviewTests(ITestOutputHelper output) : base(output) { }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    private sealed class RoutedChildRepository : ChildRepository
    {
        public RoutedChildRepository(MyAppElasticConfiguration configuration) : base(configuration)
        {
            HasParent = true;
        }
    }

    private sealed class TenantLogEventRepository : DailyLogEventWithNoCachingRepository
    {
        public TenantLogEventRepository(MyAppElasticConfiguration configuration) : base(configuration)
        {
            BeforeQuery.AddSyncHandler((_, args) => args.Query.Company("tenant"));
        }
    }

    private static string NewId(int daysAgo = 0) => ObjectId.GenerateNewId(DateTime.UtcNow.AddDays(-daysAgo)).ToString();

    private static LogEvent NewLog(int daysAgo = 0, string companyId = "tenant") => LogEventGenerator.Generate(NewId(daysAgo), companyId, date: DateTimeOffset.UtcNow.AddDays(-daysAgo));

    // 1. The old index is gone, so the page counts as removed. main and 356 patch all five with an action or JSON patch.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task F1_PatchAllAsync_WhenReindexFinishesAfterSearch_PatchesOrThrows(bool useScript)
    {
        await RemoveDataAsync(false);
        using var oldIndex = new VersionedEmployeeIndex(_configuration, 1);
        using var newIndex = new VersionedEmployeeIndex(_configuration, 2);
        await oldIndex.DeleteAsync();
        await newIndex.DeleteAsync();
        await oldIndex.ConfigureAsync();
        using var repository = new EmployeeRepository(oldIndex);
        await repository.AddAsync(Enumerable.Range(0, 5).Select(_ => EmployeeGenerator.Generate(NewId(), "before")).ToList(), o => o.ImmediateConsistency());
        await newIndex.ConfigureAsync();
        bool isMoved = false;
        repository.AfterQuery.AddHandler(async (_, _) =>
        {
            if (isMoved)
                return;

            isMoved = true;
            await newIndex.ReindexAsync();
        });

        IPatchOperation patch = useScript ? new ScriptPatch("ctx._source.name = 'after';") : new ActionPatch<Employee>(e => e.Name = "after");
        var exception = await Record.ExceptionAsync(async () =>
        {
            await repository.PatchAllAsync(q => q, patch, o => o.PageLimit(2));
        });

        await _client.Indices.RefreshAsync(newIndex.VersionedName);
        int unpatched = (await _client.SearchAsync<Employee>(s => s.Indices(newIndex.VersionedName))).Documents.Count(e => e.Name != "after");
        await oldIndex.DeleteAsync();
        await newIndex.DeleteAsync();
        Assert.True(exception is not null || unpatched is 0, $"No exception, but {unpatched} of 5 documents aren't patched");
    }

    // 2a. Only the ID and the dates are read, so the parent is unknown and the delete goes to the wrong shard. Same on main.
    [Fact]
    public async Task F2_RemoveAllAsync_WithRoutedChildrenOnSeveralShards_RemovesAll()
    {
        var index = _configuration.ParentChild;
        await _client.Indices.DeleteAsync(index.VersionedName);
        await _client.Indices.CreateAsync(index.VersionedName, c =>
        {
            index.ConfigureIndex(c);
            c.Settings(s => s.NumberOfReplicas(0).NumberOfShards(5)).AddAlias(index.Name, new Alias());
        });
        using var parentRepository = new ParentRepository(_configuration);
        using var repository = new RoutedChildRepository(_configuration);
        var parent = await parentRepository.AddAsync(ParentGenerator.Generate(NewId()), o => o.ImmediateConsistency());
        await repository.AddAsync(Enumerable.Range(0, 20).Select(_ => ChildGenerator.Generate(NewId(), parent.Id)).ToList(), o => o.ImmediateConsistency());

        long removed = await repository.RemoveAllAsync(q => q, o => o.ImmediateConsistency());

        long left = await repository.CountAsync(o => o.ImmediateConsistency());
        Assert.True(left == 20 - removed, $"Reported {removed} removed, but {left} of 20 are left");
    }

    // 2b. The index comes from the ID instead of the document's date. Same on main.
    [Fact]
    public async Task F2_RemoveAllAsync_WhenIdHasDateOfOtherIndex_Removes()
    {
        using var repository = new DailyLogEventRepository(_configuration);
        await repository.AddAsync(LogEventGenerator.Generate(NewId(), date: DateTimeOffset.UtcNow.AddDays(-4)), o => o.ImmediateConsistency());

        long removed = await repository.RemoveAllAsync(q => q, o => o.ImmediateConsistency());

        long left = await repository.CountAsync(o => o.ImmediateConsistency());
        Assert.True(left == 1 - removed, $"Reported {removed} removed, but {left} of 1 is left");
    }

    // 3. The retry pages through a live search, and each page finds more added documents. main ends.
    [Fact]
    public async Task F3_RemoveAllAsync_WhileOthersKeepAdding_Ends()
    {
        using var repository = new DailyLogEventWithNoCachingRepository(_configuration);
        var log = await repository.AddAsync(NewLog(), o => o.ImmediateConsistency());
        string index = _configuration.DailyLogEvents.GetIndex(log);
        await _client.Indices.PutSettingsAsync(index, r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)));
        await repository.SaveAsync(log);
        using var stop = new CancellationTokenSource();
        var writer = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                await _client.BulkAsync(b => b.Index(index).IndexMany(Enumerable.Range(0, 20).Select(_ => NewLog())));
                await Task.Delay(20);
            }
        });
        await Task.Delay(200);

        var remove = repository.RemoveAllAsync(q => q.Company("tenant"), o => o.PageLimit(1).Retry(1));
        bool hasEnded = await Task.WhenAny(remove, Task.Delay(TimeSpan.FromSeconds(15))) == remove;

        await stop.CancelAsync();
        await writer;
        Assert.True(hasEnded, "Still running after 15 seconds");
    }

    // 4. The filter now protects the document, but the message still says that it was removed or saved.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task F4_ByQuery_WithIdHiddenByFilter_DoesNotAnnounceIt(bool remove)
    {
        using var repository = new TenantLogEventRepository(_configuration);
        var own = NewLog();
        var hidden = NewLog(companyId: "other tenant");
        await repository.AddAsync([own, hidden], o => o.ImmediateConsistency());
        var notified = new List<string?>();
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => notified.Add(args.Message.Id));

        long count = remove
            ? await repository.RemoveAllAsync(q => q.Id(own.Id, hidden.Id))
            : await repository.PatchAllAsync(q => q.Id(own.Id, hidden.Id), new ScriptPatch("ctx._source.value = 1;"));

        Assert.Equal(1, count);
        Assert.DoesNotContain(hidden.Id, notified);
    }

    // 5. Elasticsearch answers with the hits of the other index and a failed shard. Same on main.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task F5_ByQuery_WhenSearchFailsInOneIndex_Throws(bool remove)
    {
        using var repository = new DailyLogEventRepository(_configuration);
        var logs = new[] { NewLog(), NewLog(daysAgo: 1) };
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        string index = _configuration.DailyLogEvents.GetVersionedIndex(logs[1].Date.UtcDateTime);
        await _client.Indices.DeleteAsync(index);
        await _client.Indices.CreateAsync(index, c => c.Settings(s => s.NumberOfReplicas(0)).Mappings(m => m.Dynamic(DynamicMapping.False).Properties(p => p.Keyword("id"))).AddAlias("daily-logevents", new Alias()));
        await _client.IndexAsync(logs[1], r => r.Index(index).Id(logs[1].Id).Refresh(Refresh.True));

        long count = 0;
        var exception = await Record.ExceptionAsync(async () => count = remove
            ? await repository.RemoveAllAsync(q => q.SortAscending(l => l.CompanyId))
            : await repository.PatchAllAsync(q => q.SortAscending(l => l.CompanyId), new ActionPatch<LogEvent>(l => l.Value = 1)));

        Assert.True(exception is not null || count is 2, $"No exception, but only {count} of 2 documents");
    }

    // 6a. The first page that fails ends the call. Same on main.
    [Fact]
    public async Task F6_RemoveAllAsync_WhenOnePageFails_RemovesTheOthers()
    {
        using var repository = new DailyLogEventRepository(_configuration);
        var logs = Enumerable.Range(0, 4).Select(i => NewLog(daysAgo: 3 - i)).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        await _client.Indices.PutSettingsAsync(_configuration.DailyLogEvents.GetVersionedIndex(logs[0].Date.UtcDateTime), r => r.Settings(s => s.Blocks(b => b.Write(true))));

        await Assert.ThrowsAnyAsync<Exception>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(1).Retry(0)));

        Assert.Equal(1, await repository.CountAsync(o => o.Consistency(Consistency.Immediate)));
    }

    // 6b. It counts what the search found. Same on main.
    [Fact]
    public async Task F6_RemoveAllAsync_WhenDocumentIsRemovedMeanwhile_DoesNotCountIt()
    {
        using var repository = new DailyLogEventRepository(_configuration);
        var logs = Enumerable.Range(0, 3).Select(_ => NewLog()).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        repository.DocumentsRemoving.AddHandler(async (_, _) =>
        {
            await _client.DeleteAsync(_configuration.DailyLogEvents.GetIndex(logs[0]), logs[0].Id);
        });

        Assert.Equal(2, await repository.RemoveAllAsync(q => q));
    }

    // 7. The indexed copy of the field keeps its old value. PatchAsync does the same, also on main.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task F7_Patch_WithCustomField_UpdatesWhatSearchFinds(bool byQuery)
    {
        using var repository = new EmployeeWithCustomFieldsRepository(_configuration);
        var employee = EmployeeWithCustomFieldsGenerator.Generate();
        employee.CompanyId = "1";
        employee.Data["MyField1"] = "old";
        employee = await repository.AddAsync(employee, o => o.ImmediateConsistency());
        var patch = new ActionPatch<EmployeeWithCustomFields>(e => e.Data["MyField1"] = "new");

        if (byQuery)
            await repository.PatchAllAsync(q => q.Company("1"), patch, o => o.ImmediateConsistency());
        else
            await repository.PatchAsync(employee.Id, patch, o => o.ImmediateConsistency());

        Assert.Equal(1, (await repository.FindAsync(q => q.Company("1").FilterExpression("myfield1:new"))).Total);
    }
}
