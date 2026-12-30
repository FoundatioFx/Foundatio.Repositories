using System.Threading.Tasks;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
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
    public async Task GetByIdAsync_WithCacheAndUnroutedChild_CachesItOnlyWhenConsistent(bool immediateConsistency)
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);
        await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = await repository.AddAsync(ChildGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var found = await repository.GetByIdAsync(child.Id, o => o.Cache().Consistency(immediateConsistency ? Consistency.Immediate : Consistency.Eventual));
        _cache.ResetStats();
        var foundAgain = await repository.GetByIdAsync(child.Id, o => o.ReadCache());

        // Assert
        Assert.Equal(child.Id, found?.Id);
        Assert.Equal(child.Id, foundAgain?.Id);
        Assert.Equal(immediateConsistency, _cache.Hits > 0);
    }

    [Fact]
    public async Task GetByIdAsync_WithCacheAndMissingUnroutedChild_ReturnsNull()
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);

        // Act
        var child = await repository.GetByIdAsync("missing", o => o.Cache());

        // Assert
        Assert.Null(child);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdAsync_WithCacheAndProjectionFromBeforeQuery_DoesNotCachePartialChild(bool useGetByIds)
    {
        // Arrange
        var repository = new ChildRepository(_configuration, hasParent: true);
        await _parentRepository.AddAsync(ParentGenerator.Default, o => o.ImmediateConsistency());
        var child = ChildGenerator.Default;
        child.ChildProperty = "value";
        await repository.AddAsync(child, o => o.ImmediateConsistency());

        // Act
        Child? partial;
        using (repository.BeforeQuery.AddSyncHandler((_, args) => args.Query.Include("parentId")))
        {
            partial = useGetByIds
                ? Assert.Single(await repository.GetByIdsAsync(new Ids(child.Id), o => o.Cache().ImmediateConsistency()))
                : await repository.GetByIdAsync(child.Id, o => o.Cache().ImmediateConsistency());
        }
        var full = await repository.GetByIdAsync(child.Id, o => o.Cache().ImmediateConsistency());

        // Assert
        Assert.NotNull(partial);
        Assert.Null(partial.ChildProperty);
        Assert.Equal("value", full?.ChildProperty);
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
}
