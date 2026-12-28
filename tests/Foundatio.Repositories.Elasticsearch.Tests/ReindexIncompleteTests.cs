using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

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
        Assert.Contains("1 failure(s)", ex.Reason);
        Assert.Contains("failed to parse field [name]", ex.Reason);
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
        await RecreateOldIndexAsync(shards: 2);
        await AddAsync(OldIndex, new Doc("1", "first", LongAgo), routing: "7");
        await AddAsync(OldIndex, new Doc("1", "second", LongAgo), routing: "4");
        Assert.Equal(2, await CountAsync(OldIndex));

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Equal(3, await CountAsync(errorIndex));
        var response = await _client.SearchAsync<Dictionary<string, object>>(d => d.Indices(errorIndex), TestCancellationToken);
        var routings = response.Documents.Where(d => d.ContainsKey("routing")).Select(d => d["routing"]?.ToString()).Order();
        Assert.Equal(["4", "7"], routings);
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
    public async Task ReindexAsync_WhenTheNewIndexHoldsADeletedDocument_KeepsItByDefault()
    {
        // Arrange - an interrupted reindex copied a document that was deleted from the old index since
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        await AddAsync(NewIndex, new Doc("2", "deleted since", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WithRequireEmptyIndexAndDocumentsInTheNewIndex_ThrowsBeforeCopying()
    {
        // Arrange - the earlier reindex stopped during the switch, so the old index refuses writes
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        await AddAsync(NewIndex, new Doc("2", "deleted since", LongAgo));
        await BlockWritesAsync(OldIndex);

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem() with { RequireEmptyIndex = true }));

        // Assert
        Assert.Contains("already holds 1 documents", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));
        await AddAsync(Alias, new Doc("3", "allowed", LongAgo));
    }

    [Fact]
    public async Task ReindexAsync_WithRequireEmptyIndexAndAnEmptyNewIndex_Completes()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        var workItem = CreateWorkItem() with { RequireEmptyIndex = true };

        // Act
        await _reindexer.ReindexAsync(workItem);

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));

        // Act - a queue can deliver the work item again after the alias has moved
        await _reindexer.ReindexAsync(workItem);

        // Assert
        Assert.Equal(1, await CountAsync(NewIndex));
    }

    [Fact]
    public async Task VersionedIndexReindexAsync_WithRequireEmptyIndexOnReindex_StopsUntilTheNewIndexIsDeleted()
    {
        // Arrange
        using var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        using var version2Index = new VersionedEmployeeIndex(_configuration, 2) { RequireEmptyIndexOnReindex = true };
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        await AddAsync(version2Index.VersionedName, new Doc("1", "deleted since", LongAgo));

        // Act & Assert
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => version2Index.ReindexAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // Act & Assert
        await _client.Indices.DeleteAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken);
        await version2Index.ReindexAsync();
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal(0, await CountAsync(version2Index.VersionedName));
    }

    [Fact]
    public async Task DailyIndexReindexAsync_WithRequireEmptyIndexOnReindex_StopsWhenThePartitionHoldsDocuments()
    {
        // Arrange
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2) { RequireEmptyIndexOnReindex = true };
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        var utcNow = DateTime.UtcNow;
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        string newPartition = version2Index.GetVersionedIndex(utcNow);
        await CreateIndexAsync(newPartition);
        await AddAsync(newPartition, new Doc("1", "deleted since", LongAgo));

        // Act
        var ex = await Assert.ThrowsAsync<AggregateException>(() => version2Index.ReindexAsync());

        // Assert
        Assert.Equal(newPartition, Assert.IsType<ReindexIncompleteException>(Assert.Single(ex.InnerExceptions)).NewIndex);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(85)]
    [InlineData(91)]
    public async Task ReindexAsync_WhenTheOldIndexHasUnrefreshedWrites_CopiesThem(int writeAtProgress)
    {
        // Arrange
        await RecreateOldIndexAsync(shards: 1, s => s.RefreshInterval(Duration.MinusOne));
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        bool written = false;

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (written || progress != writeAtProgress)
                return;

            written = true;
            var response = await _client.IndexAsync(new Doc("2", "unrefreshed", LongAgo), i => i.Index(OldIndex), TestCancellationToken);
            Assert.True(response.IsValidResponse);
        });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
    }

    [Theory]
    [InlineData(85, 1)]
    [InlineData(85, 3)]
    [InlineData(91, 1)]
    [InlineData(91, 3)]
    public async Task ReindexAsync_WhenTheOldIndexChangesMeanwhile_CopiesTheChanges(int changeAtProgress, int shards)
    {
        // Arrange - the times and ids don't reveal the changes, as with a write that arrives late or a patch that leaves the timestamp alone
        await RecreateOldIndexAsync(shards);
        for (int i = 0; i < 10; i++)
            await AddAsync(OldIndex, new Doc(i.ToString(), "existing", LongAgo));
        bool changed = false;
        var countsBeforeAliasMoved = new List<long>();

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is 91)
                countsBeforeAliasMoved.Add(await CountAsync(NewIndex));

            if (changed || progress != changeAtProgress)
                return;

            changed = true;
            for (int i = 5; i < 15; i++)
                await AddAsync(OldIndex, new Doc(i.ToString(), "changed", LongAgo));
        });

        // Assert
        Assert.Equal(changeAtProgress is 85 ? 15 : 10, Assert.Single(countsBeforeAliasMoved));
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        await _client.Indices.RefreshAsync(NewIndex, cancellationToken: TestCancellationToken);
        var response = await _client.SearchAsync<Doc>(d => d.Indices(NewIndex).Size(100), TestCancellationToken);
        Assert.Equal(15, response.Documents.Count);
        Assert.Equal(10, response.Documents.Count(d => d.Name is "changed"));
        Assert.False(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenOneShardChangesBeforeTheAliasMoves_DoesNotCopyTheOthersAgain()
    {
        // Arrange - with this routing the documents are in different shards, and the shard that changes has the lower sequence numbers
        await RecreateOldIndexAsync(shards: 2);
        for (int i = 0; i < 10; i++)
            await AddAsync(OldIndex, new Doc(i.ToString(), "existing", LongAgo), routing: "7");
        await AddAsync(OldIndex, new Doc("other shard", "existing", LongAgo), routing: "4");

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is not 91)
                return;

            await AddAsync(OldIndex, new Doc("other shard", "changed", LongAgo), routing: "4");
            await AddAsync(NewIndex, new Doc("9", "not copied again", LongAgo), routing: "7");
        });

        // Assert
        await _client.Indices.RefreshAsync(NewIndex, cancellationToken: TestCancellationToken);
        var response = await _client.SearchAsync<Doc>(d => d.Indices(NewIndex).Size(100), TestCancellationToken);
        Assert.Equal(11, response.Documents.Count);
        Assert.Equal("changed", response.Documents.Single(d => d.Id is "other shard").Name);
        Assert.Equal("not copied again", response.Documents.Single(d => d.Id is "9").Name);
    }

    [Fact]
    public async Task ReindexAsync_WhileOtherProcessesWrite_KeepsEveryAcceptedWrite()
    {
        // Arrange
        await RecreateOldIndexAsync(shards: 2);
        var accepted = new ConcurrentDictionary<string, string>();
        int refused = 0;
        async Task WriteAsync(string id, string name)
        {
            var response = await _client.IndexAsync(new Doc(id, name, LongAgo), d => d.Index(Alias), TestCancellationToken);
            if (response.IsValidResponse)
                accepted[id] = name;
            else if (response.ApiCallDetails.HttpStatusCode is 403)
                Interlocked.Increment(ref refused);
            else
                Assert.Fail(response.DebugInformation);
        }

        // Every document is added and updated once a little later, so that nothing repairs an update that was reverted
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var writers = Enumerable.Range(0, 8).Select(writer => Task.Run(async () =>
        {
            for (int i = 0; !stop.IsCancellationRequested; i++)
            {
                await WriteAsync($"{writer}-{i}", "added");
                if (i >= 10)
                    await WriteAsync($"{writer}-{i - 10}", "updated");
                await Task.Delay(TimeSpan.FromMilliseconds(2), TestCancellationToken);
            }
        }, TestCancellationToken)).ToList();

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());
        await Task.Delay(TimeSpan.FromMilliseconds(200), TestCancellationToken);
        await stop.CancelAsync();
        await Task.WhenAll(writers);

        // Assert
        await _client.Indices.RefreshAsync(NewIndex, cancellationToken: TestCancellationToken);
        var response = await _client.SearchAsync<Doc>(d => d.Indices(NewIndex).Size(10_000), TestCancellationToken);
        var lost = accepted.Except(response.Documents.Select(d => KeyValuePair.Create(d.Id, d.Name))).ToList();
        _logger.LogInformation("Lost {Lost} of {Accepted} documents, refused {Refused} writes", lost.Count, accepted.Count, refused);
        Assert.Empty(lost);
        Assert.Equal(accepted.Count, response.Documents.Count);
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.False(await ExistsAsync(OldIndex));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WhileItSwitches_RefusesWrites(bool deleteOld)
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        var statusCodes = new List<int?>();

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { DeleteOld = deleteOld }, async (progress, _) =>
        {
            if (progress is 91)
                await AddAsync(OldIndex, new Doc("2", "changed", LongAgo));
            else if (progress is 96)
                statusCodes.Add(await TryAddAsync(Alias));
        });

        // Assert
        Assert.NotEmpty(statusCodes);
        Assert.All(statusCodes, statusCode => Assert.Equal(403, statusCode));
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.Equal(deleteOld, !await ExistsAsync(OldIndex));
        await AddAsync(Alias, new Doc("3", "allowed", LongAgo));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldIndexIsKept_ItRefusesWritesUntilTheBlockIsRemoved()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { DeleteOld = false });

        // Assert - a write that still goes to the old index would be missing from the new one
        Assert.Equal(403, await TryAddAsync(OldIndex));
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Information && l.Message.Contains($"Keeping old index {OldIndex}, which refuses writes"));

        // Act - go back to the old index as described in the guide
        await AllowWritesAsync(OldIndex);
        await MoveAliasAsync(OldIndex);

        // Assert
        await AddAsync(Alias, new Doc("2", "allowed", LongAgo));
        Assert.Equal(2, await CountAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenAGatewayDoesNotForwardTheAliasUpdate_KeepsTheOldIndexInUse()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        var requestInvoker = new HttpRequestInvoker((handler, _) => new NoRouteHandler(handler, "/_aliases"));
        using var settings = new ElasticsearchClientSettings(new SingleNodePool(_client.ElasticsearchClientSettings.NodePool.Nodes.First().Uri), requestInvoker);
        var reindexer = new ElasticReindexer(new ElasticsearchClient(settings), _serializer, _logger);

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindexer.ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Contains("could not update aliases", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        await AddAsync(Alias, new Doc("2", "allowed", LongAgo));
        Assert.Equal(2, await CountAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenItFailsDuringTheSwitch_AllowsWritesAgain()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is 91)
                await AddAsync(OldIndex, new Doc("2", "changed", LongAgo));
            else if (progress is 96)
                throw new InvalidOperationException("Progress could not be reported");
        }));

        // Assert
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        await AddAsync(Alias, new Doc("3", "allowed", LongAgo));
    }

    [Fact]
    public async Task ReindexAsync_WhenAnEarlierProcessStoppedDuringTheSwitch_FinishesTheReindex()
    {
        // Arrange - the process stopped before the alias moved, so the old index refuses writes
        await AddAsync(OldIndex, new Doc("1", "changed", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "not copied yet", LongAgo));
        await AddAsync(NewIndex, new Doc("1", "existing", LongAgo));
        await BlockWritesAsync(OldIndex);

        // Act - writes are allowed again as soon as the reindex starts
        await _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is 0)
                await AddAsync(Alias, new Doc("3", "added", LongAgo));
        });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(3, await CountAsync(NewIndex));
        Assert.Equal("changed", (await _client.GetAsync<Doc>("1", d => d.Index(NewIndex), TestCancellationToken)).Source?.Name);
        Assert.False(await ExistsAsync(OldIndex));
        await AddAsync(Alias, new Doc("4", "allowed", LongAgo));
    }

    [Fact]
    public async Task ReindexAsync_WhenAnEarlierProcessStoppedAfterTheAliasMoved_KeepsTheOldIndexAndItsBlock()
    {
        // Arrange - it is unknown whether the documents of both indexes matched
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        await AddAsync(NewIndex, new Doc("1", "changed since", LongAgo));
        await BlockWritesAsync(OldIndex);
        await MoveAliasAsync(NewIndex);

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());

        // Assert
        Assert.Equal("changed since", (await _client.GetAsync<Doc>("1", d => d.Index(NewIndex), TestCancellationToken)).Source?.Name);
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains($"Not reindexing {OldIndex}"));
        Assert.Equal(403, await TryAddAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldIndexAllowsFewSearchResults_CopiesEveryChange()
    {
        // Arrange
        await RecreateOldIndexAsync(shards: 2, s => s.MaxResultWindow(3));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { ReindexBatchSize = 3 }, async (progress, _) =>
        {
            if (progress is not 91)
                return;

            for (int i = 0; i < 10; i++)
                await AddAsync(OldIndex, new Doc(i.ToString(), "changed", LongAgo));
        });

        // Assert
        Assert.Equal(10, await CountAsync(NewIndex));
        Assert.False(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheNewIndexDoesNotExist_DoesNotLetElasticsearchCreateIt()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));
        await _client.Indices.DeleteAsync(NewIndex, cancellationToken: TestCancellationToken);

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Contains("the new index does not exist", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        Assert.False(await ExistsAsync(NewIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheNewIndexIsDeletedDuringTheCopy_KeepsTheAlias()
    {
        // Arrange
        for (int i = 0; i < 3; i++)
            await AddAsync(OldIndex, new Doc(i.ToString(), "existing", LongAgo));

        // Act - copying the last change creates the index again
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is not 91)
                return;

            await _client.Indices.DeleteAsync(NewIndex, cancellationToken: TestCancellationToken);
            await AddAsync(OldIndex, new Doc("2", "changed", LongAgo));
        }));

        // Assert
        Assert.Contains("only 1 of 3 documents", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
        await AddAsync(Alias, new Doc("3", "allowed", LongAgo));
    }

    [Fact]
    public async Task ReindexAsync_WhenDocumentsWithTheSameIdReplaceEachOther_KeepsTheAlias()
    {
        // Arrange - these routings are stored in different shards, and the new index only has one
        await RecreateOldIndexAsync(shards: 2);
        await AddAsync(OldIndex, new Doc("1", "first", LongAgo), routing: "7");
        await AddAsync(OldIndex, new Doc("1", "second", LongAgo), routing: "4");

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Assert
        Assert.Contains("only 1 of 2 documents", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
    }

    [Fact]
    public async Task VersionedIndexReindexAsync_WhenTheNewIndexWasDeleted_CreatesItWithItsMappings()
    {
        // Arrange - the documentation says to delete an incomplete new index and to run the reindex again
        await new VersionedEmployeeIndex(_configuration, 1).ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var version2Index = new VersionedEmployeeIndex(_configuration, 2, createMappings: m => m.Dynamic(DynamicMapping.False).Properties(p => p.Keyword(e => e.Name)));
        await version2Index.ConfigureAsync();
        string expected = await GetMappingAsync(version2Index.VersionedName);
        await _client.Indices.DeleteAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken);

        // Act
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal(1, await CountAsync(version2Index.VersionedName));
        Assert.Equal(expected, await GetMappingAsync(version2Index.VersionedName));
    }

    [Fact]
    public async Task VersionedIndexReindexAsync_WhenTheOldIndexStillExists_Warns()
    {
        // Arrange - an earlier reindex moved the alias but didn't delete the old index
        using var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        using var version2Index = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Act & Assert - the old index is kept on purpose
        await _configuration.ReindexAsync([version2Index]);
        Assert.Equal(0, CountOldIndexWarnings(version1Index.VersionedName));

        // Act & Assert
        version2Index.DiscardIndexesOnReindex = true;
        await version2Index.ReindexAsync();
        Assert.Equal(1, CountOldIndexWarnings(version1Index.VersionedName));

        await _configuration.ReindexAsync([version2Index]);
        Assert.Equal(2, CountOldIndexWarnings(version1Index.VersionedName));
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
    [InlineData("noop")]
    [InlineData("delete")]
    public async Task ReindexAsync_WhenTheScriptDropsDocumentsAndTheCountsStillMatch_KeepsTheOldIndex(string operation)
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "keep", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "drop", LongAgo));

        // Act - both indexes end up with one document, but not with the same one
        await _reindexer.ReindexAsync(CreateWorkItem() with { Script = $"if (ctx._source.name == 'drop') ctx.op = '{operation}'" }, async (progress, _) =>
        {
            if (progress is 91)
                await _client.DeleteAsync(OldIndex, "1", TestCancellationToken);
        });

        // Assert
        Assert.Equal(1, await CountAsync(OldIndex));
        Assert.Equal(1, await CountAsync(NewIndex));
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains($"Keeping old index {OldIndex}"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WhenTheNewVersionDeclaresTheAlias_StillCopiesTheDocuments(bool deleteOld)
    {
        // Arrange - both indexes have the alias until the reindex removes it from the old one
        await _client.Indices.DeleteAsync(NewIndex, TestCancellationToken);
        await CreateIndexAsync(NewIndex, d => d.Aliases(a => a.Add(Alias, _ => { })));
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { DeleteOld = deleteOld });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(1, await CountAsync(NewIndex));
        Assert.Equal(deleteOld, !await ExistsAsync(OldIndex));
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
        await MoveAliasAsync(aliasedIndex);

        // Act & Assert - it is unknown whether the earlier reindex copied everything
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem()));

        // Act & Assert - a second work item for a completed reindex that keeps the old index
        var workItem = CreateWorkItem() with { DeleteOld = false };
        if (aliasedIndex is NewIndex)
            await _reindexer.ReindexAsync(workItem);
        else
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(workItem));

        // Act & Assert - the old index is only deleted after everything was copied
        await _client.Indices.DeleteAsync(OldIndex, cancellationToken: TestCancellationToken);
        await _reindexer.ReindexAsync(CreateWorkItem());

        Assert.Equal([aliasedIndex], await GetAliasedIndexesAsync());
        var document = await _client.GetAsync<Doc>("1", d => d.Index(NewIndex), TestCancellationToken);
        Assert.Equal("changed since", document.Source?.Name);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WithAStartTimeAndAMovedAlias_CopiesTheChangesSinceAndKeepsTheOldIndex(bool refusesWrites)
    {
        // Arrange - both indexes end up with the same number of documents, but not with the same ones
        await MoveAliasAsync(NewIndex);
        await AddAsync(OldIndex, new Doc("1", "old", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "missed", LongAgo.AddDays(2)));
        await AddAsync(NewIndex, new Doc("3", "added since", LongAgo.AddDays(3)));
        if (refusesWrites)
            await BlockWritesAsync(OldIndex);

        // Act
        var statusCodes = new List<int?>();
        await _reindexer.ReindexAsync(CreateWorkItem() with { StartUtc = LongAgo.AddDays(1) }, async (progress, _) =>
        {
            if (refusesWrites && progress is 0 or 91)
                statusCodes.Add(await TryAddAsync(OldIndex));
        });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.All(statusCodes, statusCode => Assert.Equal(403, statusCode));
        Assert.Equal(403, await TryAddAsync(OldIndex));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(96)]
    public async Task ReindexAsync_WithAStartTimeAndAMovedAlias_KeepsTheWriteBlockWhenItFails(int failingProgress)
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "missed", LongAgo.AddDays(2)));
        await MoveAliasAsync(NewIndex);
        await BlockWritesAsync(OldIndex);

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => _reindexer.ReindexAsync(CreateWorkItem() with { StartUtc = LongAgo.AddDays(1) }, (progress, _) =>
            progress >= failingProgress ? throw new InvalidOperationException("Progress could not be reported") : Task.CompletedTask));

        // Assert
        Assert.Equal(403, await TryAddAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WithAStartTimeAndMatchingCounts_KeepsTheOldIndex()
    {
        // Arrange - the older document was changed after an earlier reindex had copied it
        await AddAsync(NewIndex, new Doc("1", "existing", LongAgo));
        await AddAsync(OldIndex, new Doc("1", "changed", LongAgo));
        await AddAsync(OldIndex, new Doc("2", "added", LongAgo.AddDays(2)));

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem() with { StartUtc = LongAgo.AddDays(1) });

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Equal(2, await CountAsync(NewIndex));
        Assert.True(await ExistsAsync(OldIndex));
    }

    [Fact]
    public async Task ReindexAsync_WhenAnEarlierReindexTaskStillRuns_CancelsIt()
    {
        // Arrange - throttled so that it would run for minutes
        for (int i = 0; i < 20; i++)
            await _client.IndexAsync(new Doc(i.ToString(), "existing", LongAgo), d => d.Index(OldIndex), TestCancellationToken);
        await _client.Indices.RefreshAsync(OldIndex, cancellationToken: TestCancellationToken);
        await StartSlowReindexAsync();

        // Act
        await _reindexer.ReindexAsync(CreateWorkItem());

        // Assert
        Assert.Equal(20, await CountAsync(NewIndex));
        Assert.Empty(await GetReindexTasksAsync());
    }

    [Fact]
    public async Task ReindexAsync_WhenAnotherReindexStartsWithoutTheLock_CancelsItsCopy()
    {
        // Arrange
        for (int i = 0; i < 20; i++)
            await AddAsync(OldIndex, new Doc(i.ToString(), "existing", LongAgo));

        // Act - the other copy starts after the last one of this reindex, and would revert later updates
        await _reindexer.ReindexAsync(CreateWorkItem() with { DeleteOld = false }, (progress, _) => progress is 91 ? StartSlowReindexAsync() : Task.CompletedTask);

        // Assert
        Assert.Equal([NewIndex], await GetAliasedIndexesAsync());
        Assert.Empty(await GetReindexTasksAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReindexAsync_WhenAnotherReindexAllowsWritesTooEarly_DoesNotMoveTheAlias(bool blocksWritesAgain)
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act - the other reindex allows writes again, while this one has just copied the last changes
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem(), async (progress, _) =>
        {
            if (progress is 91)
            {
                await AddAsync(OldIndex, new Doc("2", "changed", LongAgo));
            }
            else if (progress is 96)
            {
                await AllowWritesAsync(OldIndex);
                await AddAsync(OldIndex, new Doc("1", "not copied", LongAgo));
                if (blocksWritesAgain)
                    await BlockWritesAsync(OldIndex);
            }
        }));

        // Assert
        Assert.Contains($"writes to {OldIndex} were allowed again too early", ex.Reason);
        Assert.Equal([OldIndex], await GetAliasedIndexesAsync());
    }

    [Fact]
    public async Task ReindexAsync_WhenAnotherReindexMovedTheAlias_Throws()
    {
        // Arrange
        await AddAsync(OldIndex, new Doc("1", "existing", LongAgo));

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => _reindexer.ReindexAsync(CreateWorkItem(), (progress, _) => progress is 91 ? MoveAliasAsync(NewIndex) : Task.CompletedTask));

        // Assert
        Assert.Contains($"{OldIndex} no longer has the alias {Alias}", ex.Reason);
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
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var version1Repository = new EmployeeRepository(version1Index);
        await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: yesterday), o => o.ImmediateConsistency());
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow, name: "original"), o => o.ImmediateConsistency());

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
        var document = await _client.GetAsync<Employee>(employee.Id, d => d.Index(version2Index.GetVersionedIndex(utcNow)), TestCancellationToken);
        Assert.Equal("changed since", document.Source?.Name);

        // Act & Assert - every partition ends up on the newest version, and the index with the errors isn't a partition
        Assert.True(await ExistsAsync($"{rejectingIndex}-error"));
        await nextIndex.ReindexAsync();
        await nextIndex.MaintainAsync();

        Assert.Equal(nextVersion, await nextIndex.GetCurrentVersionAsync());
        string[] partitions = [nextIndex.GetVersionedIndex(yesterday), nextIndex.GetVersionedIndex(utcNow)];
        Assert.Equal(partitions, (await GetAliasedIndexesAsync(nextIndex.Name)).Order());
    }

    [Fact]
    public async Task DailyIndexReindexAsync_WhenAnOldPartitionStillExists_Warns()
    {
        // Arrange - today's partition has moved but the old one wasn't deleted, and yesterday's is still outdated
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var version1Repository = new EmployeeRepository(version1Index);
        await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        await version2Index.ReindexAsync();
        await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: yesterday), o => o.ImmediateConsistency());
        version2Index.DiscardIndexesOnReindex = true;

        // Act & Assert - the outdated partition is reindexed
        await version2Index.ReindexAsync();
        Assert.False(await ExistsAsync(version1Index.GetVersionedIndex(yesterday)));
        Assert.Equal(1, CountOldIndexWarnings(version1Index.GetVersionedIndex(utcNow)));

        // Act & Assert - nothing is outdated anymore
        await version2Index.ReindexAsync();
        Assert.Equal(2, CountOldIndexWarnings(version1Index.GetVersionedIndex(utcNow)));
    }

    [Fact]
    public async Task DailyIndexReindexAsync_WhenItStopsAfterAPartitionFailed_ReportsBoth()
    {
        // Arrange - the new partition for yesterday rejects every document
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        var repository = new EmployeeRepository(version1Index);
        var utcNow = DateTime.UtcNow;
        await repository.AddAsync([EmployeeGenerator.Generate(createdUtc: utcNow.AddDays(-1)), EmployeeGenerator.Generate(createdUtc: utcNow)], o => o.ImmediateConsistency());
        await _client.Indices.CreateAsync(version2Index.GetVersionedIndex(utcNow.AddDays(-1)), d => d.Mappings(m => m.Properties(new Properties { ["id"] = new IntegerNumberProperty() })), TestCancellationToken);
        int partitions = 0;

        // Act
        var ex = await Assert.ThrowsAsync<AggregateException>(() => version2Index.ReindexAsync((_, message) =>
        {
            if (message is "Starting reindex..." && ++partitions is 2)
                throw new InvalidOperationException("Stop");

            return Task.CompletedTask;
        }));

        // Assert
        Assert.Collection(ex.InnerExceptions, e => Assert.IsType<ReindexIncompleteException>(e), e => Assert.IsType<InvalidOperationException>(e));
    }

    [Fact]
    public async Task DailyIndexMaintainAsync_WhenTheOldPartitionWasKept_LeavesTheAliasesOnTheNewOne()
    {
        // Arrange
        var utcNow = DateTime.UtcNow;
        using var version1Index = new DailyEmployeeIndex(_configuration, 1);
        using var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        await version2Index.ReindexAsync();
        Assert.True(await ExistsAsync(version1Index.GetVersionedIndex(utcNow)));

        // Act
        await version2Index.MaintainAsync();

        // Assert
        string newPartition = version2Index.GetVersionedIndex(utcNow);
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync(version2Index.GetIndex(utcNow))));
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync(version2Index.Name)));
        Assert.Equal(newPartition, Assert.Single(await GetAliasedIndexesAsync($"{version2Index.Name}-last7days")));
    }

    [Fact]
    public async Task MonthlyIndexMaintainAsync_WithAnErrorIndex_LeavesItAlone()
    {
        // Arrange
        using var index = new MonthlyEmployeeIndex(_configuration, 1) { MaxIndexAge = TimeSpan.FromDays(90) };
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await new EmployeeRepository(index).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
        string partition = index.GetVersionedIndex(DateTime.UtcNow);
        await CreateIndexAsync($"{partition}-error");

        // Act
        await index.MaintainAsync();

        // Assert
        Assert.True(await ExistsAsync($"{partition}-error"));
        Assert.Equal(partition, Assert.Single(await GetAliasedIndexesAsync(index.Name)));
        Assert.Equal(1, await index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WithOutdatedDailyIndex_DoesNotNeedAWorkItemQueue()
    {
        // Arrange - no queue, because it would not be used
        using var configuration = new MyAppElasticConfiguration(null!, _cache, _messageBus, Log);
        using var version1Index = new DailyEmployeeIndex(configuration, 1);
        using var version2Index = new DailyEmployeeIndex(configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());

        // Act
        await configuration.ConfigureIndexesAsync([version2Index]);

        // Assert
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains(version2Index.Name) && l.Message.Contains("ReindexAsync"));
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

    /// <summary>Answers requests to the path with an empty 404, like a gateway that doesn't know it.</summary>
    private sealed class NoRouteHandler(HttpMessageHandler innerHandler, string path) : DelegatingHandler(innerHandler)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            return String.Equals(request.RequestUri!.AbsolutePath, path)
                ? Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request })
                : base.SendAsync(request, cancellationToken);
        }
    }

    private sealed record Doc(string Id, string Name, DateTime UpdatedUtc);

    private static ReindexWorkItem CreateWorkItem()
    {
        return new ReindexWorkItem { OldIndex = OldIndex, NewIndex = NewIndex, Alias = Alias, TimestampField = "updatedUtc", DeleteOld = true };
    }

    private async Task RecreateOldIndexAsync(int shards, Action<IndexSettingsDescriptor>? configure = null)
    {
        await _client.Indices.DeleteAsync(OldIndex, cancellationToken: TestCancellationToken);
        await CreateIndexAsync(OldIndex, d => d.Aliases(a => a.Add(Alias, _ => { })).Settings(s =>
        {
            s.NumberOfShards(shards).NumberOfReplicas(0);
            configure?.Invoke(s);
        }));
    }

    private async Task<string> GetMappingAsync(string index)
    {
        var response = await _client.Indices.GetMappingAsync(d => d.Indices(index), TestCancellationToken);
        Assert.True(response.IsValidResponse);
        return Encoding.UTF8.GetString(response.ApiCallDetails.ResponseBodyInBytes!);
    }

    private async Task BlockWritesAsync(string index)
    {
        var response = await _client.Indices.AddBlockAsync(index, IndicesBlockOptions.Write, TestCancellationToken);
        Assert.True(response.ShardsAcknowledged);
    }

    private async Task AllowWritesAsync(string index)
    {
        var response = await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(index, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), TestCancellationToken);
        Assert.True(response.IsValidResponse);
    }

    private async Task MoveAliasAsync(string index)
    {
        var response = await _client.Indices.UpdateAliasesAsync(d => d.Actions(
            a => a.Remove(r => r.Alias(Alias).Index($"{Alias}-*")),
            a => a.Add(r => r.Alias(Alias).Index(index))), TestCancellationToken);
        Assert.True(response.IsValidResponse);
    }

    /// <summary>
    /// Starts a copy that Elasticsearch throttles so much that it would run for minutes.
    /// </summary>
    private async Task StartSlowReindexAsync()
    {
        var response = await _client.ReindexAsync(d => d.Source(s => s.Indices(OldIndex).Size(1)).Dest(s => s.Index(NewIndex)).RequestsPerSecond(0.1f).WaitForCompletion(false), TestCancellationToken);
        Assert.NotNull(response.Task);
    }

    private async Task<IEnumerable<TaskId>> GetReindexTasksAsync()
    {
        var response = await _client.Tasks.ListAsync(d => d.Actions("*reindex"), TestCancellationToken);
        Assert.True(response.IsValidResponse);
        return response.Nodes?.Values.SelectMany(n => n.Tasks.Keys) ?? [];
    }

    private int CountOldIndexWarnings(string index) => Log.LogEntries.Count(l => l.LogLevel is LogLevel.Warning && l.Message.Contains($"Old index {index} still exists"));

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

    /// <summary>Returns the status code of a write, which is 403 if the index refuses it.</summary>
    private async Task<int?> TryAddAsync(string index)
    {
        var response = await _client.IndexAsync(new Doc("late", "late", LongAgo), d => d.Index(index), TestCancellationToken);
        return response.ApiCallDetails.HttpStatusCode;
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
