using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ParentChildTests : ElasticRepositoryTestBase
{
    private readonly IParentRepository _parentRepository;
    private readonly IChildRepository _childRepository;

    public ParentChildTests(ITestOutputHelper output) : base(output)
    {
        _parentRepository = new ParentRepository(_configuration);
        _childRepository = new ChildRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task Add()
    {
        var parent = ParentGenerator.Default;
        parent = await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        Assert.NotNull(parent);
        Assert.NotNull(parent.Id);

        var child = ChildGenerator.Default;
        child = await _childRepository.AddAsync(child, o => o.ImmediateConsistency());
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        child = await _childRepository.GetByIdAsync(new Id(child.Id, parent.Id));
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        child = await _childRepository.GetByIdAsync(child.Id);
        Assert.NotNull(child);
        Assert.NotNull(child.Id);
    }

    [Fact]
    public async Task GetByIds()
    {
        var parent1 = ParentGenerator.Generate();
        parent1 = await _parentRepository.AddAsync(parent1, o => o.ImmediateConsistency());
        Assert.NotNull(parent1);
        Assert.NotNull(parent1.Id);

        var child1 = ChildGenerator.Generate(parentId: parent1.Id);
        child1 = await _childRepository.AddAsync(child1, o => o.ImmediateConsistency());
        Assert.NotNull(child1);
        Assert.NotNull(child1.Id);

        var parent2 = ParentGenerator.Generate();
        parent2 = await _parentRepository.AddAsync(parent2, o => o.ImmediateConsistency());
        Assert.NotNull(parent2);
        Assert.NotNull(parent2.Id);

        var child2 = ChildGenerator.Generate(parentId: parent2.Id);
        child2 = await _childRepository.AddAsync(child2, o => o.ImmediateConsistency());
        Assert.NotNull(child2);
        Assert.NotNull(child2.Id);

        var ids = new Ids(child1.Id, child2.Id);

        var results = await _childRepository.GetByIdsAsync(ids);
        Assert.NotNull(results);
        Assert.Equal(2, results.Count);

        var idsWithRouting = new Ids(new Id(child1.Id, parent1.Id), new Id(child2.Id, parent2.Id));

        var resultsWithRouting = await _childRepository.GetByIdsAsync(idsWithRouting);
        Assert.NotNull(resultsWithRouting);
        Assert.Equal(2, resultsWithRouting.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task GetByIdAsync_WithoutRouting_CachesChildByIdOnlyWhenConsistent(bool immediateConsistency)
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await repository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var found = await repository.GetByIdAsync(child.Id, o => o.Cache().Consistency(immediateConsistency ? Consistency.Immediate : Consistency.Eventual));
        _cache.ResetStats();
        var unrouted = await repository.GetByIdAsync(child.Id, o => o.ReadCache());
        var routed = await repository.GetByIdAsync(new Id(child.Id, parent.Id), o => o.ReadCache());

        // Assert
        Assert.Equal(child.Id, found?.Id);
        Assert.Equal(child.Id, unrouted?.Id);
        Assert.Equal(child.Id, routed?.Id);
        Assert.Equal(immediateConsistency ? 2 : 0, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdAsync_WithCacheAndMissingChild_ReturnsNull()
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);

        // Act
        var child = await repository.GetByIdAsync(ObjectId.GenerateNewId().ToString(), o => o.Cache());

        // Assert
        Assert.Null(child);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WithRoutedChildren_InvalidatesAndPublishesDocumentIds(int count)
    {
        // Arrange
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var children = Enumerable.Range(0, count).Select(_ => ChildGenerator.Generate(ObjectId.GenerateNewId().ToString(), parent.Id)).ToList();
        await _childRepository.AddAsync(children, o => o.ImmediateConsistency());

        var ids = new Ids(children.Select(c => new Id(c.Id, parent.Id)));
        await _childRepository.GetByIdsAsync(ids, o => o.Cache());

        var publishedIds = new ConcurrentBag<string?>();
        var published = new AsyncCountdownEvent(children.Count);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            publishedIds.Add(msg.Id);
            published.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _childRepository.PatchAsync(ids, new ScriptPatch("ctx._source.childProperty = 'patched';"));

        // Assert
        var results = await _childRepository.GetByIdsAsync(ids, o => o.Cache());
        Assert.Equal(children.Count, results.Count);
        Assert.All(results, c => Assert.Equal("patched", c.ChildProperty));
        await published.WaitAsync(new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token);
        Assert.Equal(children.Select(c => c.Id).Order(), publishedIds.Order());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithCachedChild_ReturnsItOnceFromCache(bool withRouting)
    {
        // Arrange
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await _childRepository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());
        var ids = new Ids(withRouting ? new Id(child.Id, parent.Id) : new Id(child.Id));
        await _childRepository.GetByIdsAsync(ids, o => o.Cache());
        _cache.ResetStats();

        // Act
        var results = await _childRepository.GetByIdsAsync(ids, o => o.Cache());

        // Assert
        Assert.Equal(child.Id, Assert.Single(results).Id);
        Assert.Equal(1, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdsAsync_WithChildCachedFromAnotherRoute_ReadsTheRequestedRoute()
    {
        // Arrange
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await _childRepository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());
        await _childRepository.GetByIdsAsync(new Ids(new Id(child.Id, parent.Id)), o => o.Cache());
        string cacheKey = Assert.Single(_cache.Keys);
        var otherChild = ChildGenerator.Generate(child.Id, "other-parent");
        await _cache.SetAsync<ICollection<FindHit<Child>>>(cacheKey, [new FindHit<Child>(child.Id, otherChild, 0, routing: "other-parent")]);

        // Act
        var single = await _childRepository.GetByIdAsync(new Id(child.Id, parent.Id), o => o.ReadCache());
        var results = await _childRepository.GetByIdsAsync(new Ids(new Id(child.Id, parent.Id)), o => o.Cache());

        // Assert
        Assert.Equal(parent.Id, single?.ParentId);
        Assert.Equal(parent.Id, Assert.Single(results).ParentId);
    }

    [Fact]
    public async Task GetByIdsAsync_WithChildStoredUnderAnotherRoute_ReturnsOnlyTheRequestedRoute()
    {
        // Arrange
        var index = await ConfigureShardedIndexAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        var repository = new ChildRepository(index, hasParent: true);
        await repository.AddAsync(ChildGenerator.Generate("child", "parent-1"), o => o.ImmediateConsistency());

        // Act
        var single = await repository.GetByIdAsync(new Id("child", "parent-2"));
        var results = await repository.GetByIdsAsync(new Ids(new Id("child", "parent-2")));

        // Assert
        Assert.Null(single);
        Assert.Empty(results);

        // Act
        await repository.AddAsync(ChildGenerator.Generate("child", "parent-2"), o => o.ImmediateConsistency());
        var unrouted = await repository.GetByIdsAsync(new Ids("child"));
        var routed = await repository.GetByIdsAsync(new Ids(new Id("child", "parent-2"), new Id("child", "missing")));

        // Assert
        Assert.Equal(["parent-1", "parent-2"], unrouted.Select(c => c.ParentId).Order());
        Assert.Equal("parent-2", Assert.Single(routed).ParentId);

        // Act
        await repository.GetByIdsAsync(new Ids("child"), o => o.Cache().ImmediateConsistency());
        _cache.ResetStats();
        var cached = await repository.GetByIdsAsync(new Ids("child"), o => o.ReadCache());

        // Assert
        Assert.Equal(["parent-1", "parent-2"], cached.Select(c => c.ParentId).Order());
        Assert.Equal(1, _cache.Hits);
    }

    [Fact]
    public async Task RemoveAsync_WithChildStoredUnderAnotherRoute_DoesNotRemoveIt()
    {
        // Arrange
        var index = await ConfigureShardedIndexAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        var repository = new ChildRepository(index, hasParent: true);
        await repository.AddAsync(ChildGenerator.Generate("child", "parent-1"), o => o.ImmediateConsistency());

        // Act
        await repository.RemoveAsync(new Id("child", "parent-2"), o => o.ImmediateConsistency());

        // Assert
        Assert.NotNull(await repository.GetByIdAsync(new Id("child", "parent-1")));
    }

    [Fact]
    public async Task SaveAsync_WithChildMovedToAnotherParent_FindsTheOriginal()
    {
        // Arrange
        var index = await ConfigureShardedIndexAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        var repository = new ChildRepository(index, hasParent: true);
        var child = await repository.AddAsync(ChildGenerator.Generate("child", "parent-1"), o => o.ImmediateConsistency());
        string? originalParentId = null;
        repository.DocumentsSaving.AddHandler((_, args) =>
        {
            originalParentId = Assert.Single(args.Documents).Original?.ParentId;
            return Task.CompletedTask;
        });

        // Act
        child.ParentId = "parent-2";
        await repository.SaveAsync(child, o => o.Originals());

        // Assert
        Assert.Equal("parent-1", originalParentId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithSearchForRemainingIds_ReturnsChildOnce(bool withOtherRoute)
    {
        // Arrange: the index has one shard, so Elasticsearch also finds the child through another route.
        var repository = new ChildRepository(_configuration, hasParent: true);
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await repository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());
        var ids = withOtherRoute ? new Ids(new Id(child.Id, "other-parent")) : new Ids(new Id(child.Id), new Id(child.Id, parent.Id));

        // Act
        var results = await repository.GetByIdsAsync(ids);

        // Assert
        Assert.Equal(child.Id, Assert.Single(results).Id);
    }

    [Fact]
    public async Task GetByIdsAsync_WithChildRequestedWithAndWithoutRouting_ReturnsItOnce()
    {
        // Arrange: the index has one shard, so Elasticsearch finds the child for both IDs.
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await _childRepository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var results = await _childRepository.GetByIdsAsync(new Ids(new Id(child.Id), new Id(child.Id, parent.Id)));

        // Assert
        Assert.Equal(child.Id, Assert.Single(results).Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithProjectionAddedToOptionsByBeforeQuery_DoesNotCachePartialDocumentById(bool multiple)
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);
        repository.BeforeQuery.AddHandler((_, args) =>
        {
            args.Options.Include("id");
            return Task.CompletedTask;
        });
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = ChildGenerator.Default;
        child.ChildProperty = "value";
        await _childRepository.AddAsync(child, o => o.ImmediateConsistency());

        // Act
        var partial = multiple
            ? Assert.Single(await repository.GetByIdsAsync(new Ids(child.Id), o => o.Cache().ImmediateConsistency()))
            : await repository.GetByIdAsync(child.Id, o => o.Cache().ImmediateConsistency());
        var full = await _childRepository.GetByIdAsync(new Id(child.Id, parent.Id), o => o.ReadCache());

        // Assert
        Assert.NotNull(partial);
        Assert.Null(partial.ChildProperty);
        Assert.Equal("value", full?.ChildProperty);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithProjectionAndDeletedOnlyMode_ReturnsDeletedChild(bool withRouting)
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);
        var parent = await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = ChildGenerator.Default;
        child.IsDeleted = true;
        await repository.AddAsync(child, o => o.ImmediateConsistency());

        // Act
        var results = await repository.GetByIdsAsync(new Ids(new Id(child.Id, withRouting ? parent.Id : null)),
            o => o.Include(c => c.Id).SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly));

        // Assert
        Assert.Equal(child.Id, Assert.Single(results).Id);
    }

    [Fact]
    public async Task GetByIdsAsync_WithUnavailableIndexAndNoRouting_ThrowsWhenThrowOnMultiGetErrors()
    {
        // Arrange
        // Without routing, a child can't be read with a multi-get and is only found by the fallback search.
        using var repository = new ChildRepository(_configuration, hasParent: true);
        var parent = await _parentRepository.AddAsync(ParentGenerator.Generate(), o => o.ImmediateConsistency());
        var child = await repository.AddAsync(ChildGenerator.Generate(parentId: parent.Id), o => o.ImmediateConsistency());
        Assert.Single(await repository.GetByIdsAsync([child.Id], o => o.ThrowOnMultiGetErrors()));

        var closeResponse = await _client.Indices.CloseAsync(_configuration.ParentChild.VersionedName, TestCancellationToken);
        Assert.True(closeResponse.IsValidResponse, closeResponse.DebugInformation);

        // Act & Assert
        Assert.Empty(await repository.GetByIdsAsync([child.Id], o => o.ThrowOnMultiGetErrors(false)));
        await Assert.ThrowsAsync<DocumentException>(() => repository.GetByIdsAsync([child.Id], o => o.ThrowOnMultiGetErrors()));
        // A point in time skips closed indexes when it is opened, so the search would not notice them.
        await Assert.ThrowsAsync<DocumentException>(() => repository.GetByIdsAsync([child.Id], o => o.SearchAfterPaging(SearchAfterPagingMode.PointInTime).ThrowOnMultiGetErrors()));
        await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAsync(child.Id));

        // Act & Assert: without an index there are no documents.
        var deleteResponse = await _client.Indices.DeleteAsync(_configuration.ParentChild.VersionedName, TestCancellationToken);
        Assert.True(deleteResponse.IsValidResponse, deleteResponse.DebugInformation);
        Assert.Empty(await repository.GetByIdsAsync([child.Id], o => o.ThrowOnMultiGetErrors()));
        await repository.RemoveAsync(child.Id);
    }

    [Fact]
    public async Task RemoveAsync_WithSoftDeletedParentAndChildAndNoRouting_RemovesChild()
    {
        // Arrange: without routing, only a search can find the child.
        var repository = new ChildRepository(_configuration, hasParent: true);
        var parent = ParentGenerator.Default;
        parent.IsDeleted = true;
        await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        var child = ChildGenerator.Default;
        child.IsDeleted = true;
        await repository.AddAsync(child, o => o.ImmediateConsistency());

        // Act
        await repository.RemoveAsync(child.Id);

        // Assert
        Assert.Null(await repository.GetByIdAsync(new Id(child.Id, parent.Id), o => o.IncludeSoftDeletes()));
    }

    [Fact]
    public async Task DeletedParentWillFilterChild()
    {
        var parent = ParentGenerator.Default;
        parent = await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        Assert.NotNull(parent);
        Assert.NotNull(parent.Id);

        var child = ChildGenerator.Default;
        child = await _childRepository.AddAsync(child, o => o.ImmediateConsistency());
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        parent.IsDeleted = true;
        await _parentRepository.SaveAsync(parent, o => o.ImmediateConsistency());
        Assert.Equal(0, await _childRepository.CountAsync());

        parent.IsDeleted = false;
        await _parentRepository.SaveAsync(parent, o => o.ImmediateConsistency());
        Assert.Equal(1, await _childRepository.CountAsync());
    }

    [Fact]
    public async Task CanQueryByParent()
    {
        var parent = ParentGenerator.Default;
        parent = await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        Assert.NotNull(parent);
        Assert.NotNull(parent.Id);

        await _parentRepository.AddAsync(ParentGenerator.Generate(), o => o.ImmediateConsistency());

        var child = ChildGenerator.Default;
        child = await _childRepository.AddAsync(child, o => o.ImmediateConsistency());
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        var childResults = await _childRepository.FindAsync(q => q.ParentQuery(p => p.Id(parent.Id)), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Equal(1, childResults.Total);
    }

    [Fact]
    public async Task CanQueryByChild()
    {
        var parent = ParentGenerator.Default;
        parent = await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        Assert.NotNull(parent);
        Assert.NotNull(parent.Id);

        var child = ChildGenerator.Default;
        child = await _childRepository.AddAsync(child, o => o.ImmediateConsistency());
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        await _childRepository.AddAsync(ChildGenerator.Generate(parentId: parent.Id), o => o.ImmediateConsistency());
        Assert.Equal(2, await _childRepository.CountAsync());

        var parentResults = await _parentRepository.FindAsync(q => q.ChildQuery(new RepositoryQuery<Child>().FilterExpression("id:" + child.Id)));
        Assert.Equal(1, parentResults.Total);
    }

    [Fact]
    public async Task CanDeleteParentChild()
    {
        var parent = ParentGenerator.Default;
        parent = await _parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        Assert.NotNull(parent);
        Assert.NotNull(parent.Id);

        var child = ChildGenerator.Default;
        child = await _childRepository.AddAsync(child, o => o.ImmediateConsistency());
        Assert.NotNull(child);
        Assert.NotNull(child.Id);

        await _childRepository.RemoveAsync(child.Id, o => o.ImmediateConsistency());
        var result = await _childRepository.GetByIdAsync(child.Id);
        Assert.Null(result);
    }

    /// <summary>
    /// Creates an index in which "parent-1" and "parent-2" are stored in different shards.
    /// </summary>
    private async Task<ParentChildIndex> ConfigureShardedIndexAsync()
    {
        var index = new ParentChildIndex(_configuration, "parentchild-sharded", shards: 5);
        await index.DeleteAsync();
        await index.ConfigureAsync();
        await new ParentRepository(index).AddAsync([ParentGenerator.Generate("parent-1"), ParentGenerator.Generate("parent-2")], o => o.ImmediateConsistency());
        return index;
    }
}
