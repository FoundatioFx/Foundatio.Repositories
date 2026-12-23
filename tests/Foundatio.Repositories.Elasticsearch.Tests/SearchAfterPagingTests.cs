using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class SearchAfterPagingTests : ElasticRepositoryTestBase
{
    private readonly EmployeeRepository _employeeRepository;
    private readonly DailyLogEventRepository _dailyRepository;

    public SearchAfterPagingTests(ITestOutputHelper output) : base(output)
    {
        _employeeRepository = new EmployeeRepository(_configuration);
        _dailyRepository = new DailyLogEventRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task BatchProcessAsync_WhenAborted_ClosesPointInTime()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        string? pointInTimeId = null;

        // Act
        await _employeeRepository.BatchProcessAsync(q => q, results =>
        {
            pointInTimeId = results.GetPointInTimeId();
            return Task.FromResult(false);
        }, o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));

        // Assert
        Assert.NotNull(pointInTimeId);
        Assert.False(await _employeeRepository.ClosePointInTimeAsync(pointInTimeId));
    }

    [Fact]
    public async Task BatchProcessAsync_WhenAborted_ClearsScroll()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        string? scrollId = null;

        // Act
        await _employeeRepository.BatchProcessAsync(q => q, results =>
        {
            scrollId = results.GetScrollId();
            return Task.FromResult(false);
        }, o => o.PageLimit(1).SnapshotPaging());

        // Assert
        Assert.NotNull(scrollId);
        Assert.False(await ClearScrollAsync(scrollId));
    }

    [Fact]
    public async Task FindAsync_WhenAfterQueryThrows_ClearsScroll()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        string? scrollId = null;
        _employeeRepository.AfterQuery.AddHandler((_, args) =>
        {
            scrollId = args.Result.GetScrollId();
            throw new InvalidOperationException("AfterQuery failed");
        });

        // Act
        await Assert.ThrowsAnyAsync<Exception>(() => _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SnapshotPaging()));

        // Assert
        Assert.NotNull(scrollId);
        Assert.False(await ClearScrollAsync(scrollId));
    }

    [Fact]
    public async Task NextPageAsync_WithExpiredScroll_ThrowsDocumentException()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SnapshotPaging());
        Assert.True(await ClearScrollAsync(results.GetScrollId()));

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());
    }

    [Fact]
    public async Task NextPageAsync_WithScrollAndDeletedIndex_ThrowsDocumentException()
    {
        // Arrange
        var utcDate = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        await _dailyRepository.AddAsync([
            LogEventGenerator.Generate(createdUtc: utcDate),
            LogEventGenerator.Generate(createdUtc: utcDate),
            LogEventGenerator.Generate(createdUtc: utcDate.AddDays(1))
        ], o => o.ImmediateConsistency());
        var results = await _dailyRepository.FindAsync(q => q.Index(utcDate, utcDate.AddDays(1)), o => o.PageLimit(1).SnapshotPaging());

        // Act
        // The remaining index still answers, so Elasticsearch reports a successful but partial page.
        await _client.Indices.DeleteAsync(_configuration.DailyLogEvents.GetVersionedIndex(utcDate), TestCancellationToken);

        // Assert
        await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());
    }

    [Fact]
    public async Task FindAsync_WithSnapshotPagingAndFailedShard_ThrowsDocumentException()
    {
        // Arrange
        // Elasticsearch can't sort the second index, because it maps id as text.
        var utcDate = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        string textIndex = $"{_configuration.DailyLogEvents.Name}-{utcDate.AddDays(1):yyyy.MM.dd}";
        await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: utcDate), o => o.ImmediateConsistency());

        try
        {
            await _client.IndexAsync(new { id = ObjectId.GenerateNewId().ToString(), date = utcDate }, i => i.Index(textIndex).Refresh(Refresh.True), TestCancellationToken);

            // Act & Assert
            await Assert.ThrowsAsync<DocumentException>(() => _dailyRepository.FindAsync(q => q.Index(utcDate, utcDate.AddDays(1)), o => o.SnapshotPaging()));
        }
        finally
        {
            await _client.Indices.DeleteAsync(textIndex, TestCancellationToken);
        }
    }

    [Fact]
    public async Task CountAsync_WithPointInTimePaging_CountsOnlyRepositoryIndex()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        await _dailyRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());

        // Act
        var count = await _employeeRepository.CountAsync(q => q, o => o.IncludeSoftDeletes().SearchAfterPaging(SearchAfterPagingMode.PointInTime));

        // Assert
        Assert.Equal(2, count.Total);
    }

    [Fact]
    public async Task FindAsync_WhenAfterQueryThrows_ClosesPointInTime()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        string? pointInTimeId = null;
        _employeeRepository.AfterQuery.AddHandler((_, args) =>
        {
            pointInTimeId = args.Result.GetPointInTimeId();
            throw new InvalidOperationException("AfterQuery failed");
        });

        // Act
        await Assert.ThrowsAnyAsync<Exception>(() => _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime)));

        // Assert
        Assert.NotNull(pointInTimeId);
        Assert.False(await _employeeRepository.ClosePointInTimeAsync(pointInTimeId));
    }

    [Fact]
    public async Task FindAsync_WithReusedOptions_DoesNotCloseCallerPointInTime()
    {
        // Arrange
        await AddEmployeesAsync("Aaron");
        var options = new CommandOptions<Employee>().SearchAfterPaging(SearchAfterPagingMode.PointInTime);
        await _employeeRepository.FindAsync(new RepositoryQuery<Employee>(), options);

        var response = await _client.OpenPointInTimeAsync(_configuration.Employees.Name, p => p.KeepAlive("1m"), TestCancellationToken);

        // Act
        await _employeeRepository.FindAsync(new RepositoryQuery<Employee>(), options.PointInTimeId(response.Id));

        // Assert
        Assert.True(await _employeeRepository.ClosePointInTimeAsync(response.Id));
    }

    [Fact]
    public async Task NextPageAsync_WithExpiredPointInTime_ThrowsDocumentException()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));
        Assert.True(await _employeeRepository.ClosePointInTimeAsync(results));

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());
    }

    [Fact]
    public async Task FindAsync_WithPointInTimePagingAndMissingIndex_ReturnsEmptyResults()
    {
        // Arrange
        var utcDate = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        // Act
        var results = await _dailyRepository.FindAsync(q => q.Index(utcDate, utcDate), o => o.SearchAfterPaging(SearchAfterPagingMode.PointInTime));

        // Assert
        Assert.Empty(results.Documents);
        Assert.False(results.HasMore);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsync_WithCacheAndCursor_ReturnsRequestedPage(bool searchBefore)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var page = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.Cache("employees").PageLimit(1).SearchAfterPaging());
        string? firstPageToken = page.GetSearchAfterToken();

        // Act
        page = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.Cache("employees").PageLimit(1).SearchAfterToken(firstPageToken, _serializer));
        Assert.Equal("Blake", Assert.Single(page.Documents).Name);

        string? secondPageToken = searchBefore ? page.GetSearchBeforeToken() : page.GetSearchAfterToken();
        page = searchBefore
            ? await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.Cache("employees").PageLimit(1).SearchBeforeToken(secondPageToken, _serializer))
            : await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.Cache("employees").PageLimit(1).SearchAfterToken(secondPageToken, _serializer));

        // Assert
        Assert.Equal(searchBefore ? "Aaron" : "Charlie", Assert.Single(page.Documents).Name);
    }

    [Fact]
    public async Task NextPageAsync_AfterSearchBefore_ReturnsFollowingPage()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie", "Daniel");
        var lastPage = await _employeeRepository.FindAsync(q => q.SortDescending(e => e.Name), o => o.PageLimit(1).SearchAfterPaging());
        string? beforeAaron = null;
        do
        {
            beforeAaron = lastPage.GetSearchBeforeToken() ?? beforeAaron;
        } while (await lastPage.NextPageAsync());

        var results = await _employeeRepository.FindAsync(q => q.SortDescending(e => e.Name), o => o.PageLimit(1).SearchBeforeToken(beforeAaron, _serializer));
        Assert.Equal("Blake", Assert.Single(results.Documents).Name);

        // Act
        Assert.True(await results.NextPageAsync());

        // Assert
        Assert.Equal("Aaron", Assert.Single(results.Documents).Name);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FindAsync_WithOneNullToken_UsesOtherToken(bool searchBefore)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var page = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchAfterPaging());
        Assert.True(await page.NextPageAsync());
        string? before = searchBefore ? page.GetSearchBeforeToken() : null;
        string? after = searchBefore ? null : page.GetSearchAfterToken();

        // Act
        var beforeFirst = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchBeforeToken(before, _serializer).SearchAfterToken(after, _serializer));
        var afterFirst = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchAfterToken(after, _serializer).SearchBeforeToken(before, _serializer));

        // Assert
        string expected = searchBefore ? "Aaron" : "Charlie";
        Assert.Equal(expected, Assert.Single(beforeFirst.Documents).Name);
        Assert.Equal(expected, Assert.Single(afterFirst.Documents).Name);
    }

    [Fact]
    public async Task FindAsync_WithPointInTimeAndTiedSorts_PagesBackward()
    {
        // Arrange
        // The same id in two daily indexes leaves only the point in time's shard order to separate the documents.
        string id = ObjectId.GenerateNewId().ToString();
        string companyId = ObjectId.GenerateNewId().ToString();
        var utcDate = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        await _dailyRepository.AddAsync(LogEventGenerator.Generate(id: id, companyId: companyId, createdUtc: utcDate), o => o.ImmediateConsistency());
        await _dailyRepository.AddAsync(LogEventGenerator.Generate(id: id, companyId: companyId, createdUtc: utcDate.AddDays(1)), o => o.ImmediateConsistency());

        var results = await _dailyRepository.FindAsync(q => q.Company(companyId), o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));
        string? pointInTimeId = results.GetPointInTimeId();
        var firstDate = Assert.Single(results.Documents).CreatedUtc;

        try
        {
            var secondPage = await _dailyRepository.FindAsync(q => q.Company(companyId), o => o.PageLimit(1)
                .SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchAfterToken(results.GetSearchAfterToken(), _serializer));
            Assert.NotEqual(firstDate, Assert.Single(secondPage.Documents).CreatedUtc);

            // Act
            var backToFirst = await _dailyRepository.FindAsync(q => q.Company(companyId), o => o.PageLimit(1)
                .SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchBeforeToken(secondPage.GetSearchBeforeToken(), _serializer));

            // Assert
            Assert.Equal(firstDate, Assert.Single(backToFirst.Documents).CreatedUtc);
        }
        finally
        {
            await _dailyRepository.ClosePointInTimeAsync(pointInTimeId);
        }
    }

    [Theory]
    [InlineData(SortOrder.Asc)]
    [InlineData(SortOrder.Desc)]
    public async Task FindAsync_WithMissingAndMultipleSortValues_PagesBackwardInSameOrder(SortOrder order)
    {
        // Arrange
        // Ascending sorts compare the lowest value of an array and descending sorts the highest; missing values are last in both.
        using var index = new TaggedIndex(_configuration);
        using var repository = new TaggedRepository(index);
        await index.DeleteAsync();

        try
        {
            await repository.AddAsync(
            [
                new Tagged { Id = "1", Tags = ["a", "z"] },
                new Tagged { Id = "2", Tags = ["b", "y"] },
                new Tagged { Id = "3", Tags = ["c"] },
                new Tagged { Id = "4" }
            ], o => o.ImmediateConsistency());
            var results = await repository.FindAsync(q => q.Sort(t => t.Tags, order), o => o.PageLimit(1).SearchAfterPaging());
            string? token = null;
            var forward = new List<string>();
            do
            {
                forward.Add(Assert.Single(results.Documents).Id);
                token = results.GetSearchBeforeToken() ?? token;
            } while (await results.NextPageAsync());

            // Act
            var backward = await repository.FindAsync(q => q.Sort(t => t.Tags, order), o => o.SearchBeforeToken(token, _serializer));

            // Assert
            Assert.Equal(["1", "2", "3", "4"], forward);
            Assert.Equal(["1", "2", "3"], backward.Documents.Select(d => d.Id));
        }
        finally
        {
            await index.DeleteAsync();
        }
    }

    [Theory]
    [InlineData(null, SortOrder.Asc)]
    [InlineData(SortOrder.Desc, SortOrder.Asc)]
    [InlineData(SortOrder.Asc, SortOrder.Desc)]
    public void ReverseOrder_WithScore_ReversesDescendingDefault(SortOrder? order, SortOrder expected)
    {
        // Arrange
        SortOptions field = new FieldSort { Field = "_score", Order = order };
        var score = new SortOptions { Score = new ScoreSort { Order = order } };

        // Act
        field.ReverseOrder();
        score.ReverseOrder();

        // Assert
        Assert.Equal(expected, field.Field!.Order);
        Assert.Null(field.Field.Missing);
        Assert.Null(field.Field.Mode);
        Assert.Equal(expected, score.Score!.Order);
    }

    private async Task<bool> ClearScrollAsync(string? scrollId)
    {
        var response = await _client.ClearScrollAsync(s => s.ScrollId(scrollId!), TestCancellationToken);
        return response.IsValidResponse && response.NumFreed > 0;
    }

    private Task AddEmployeesAsync(params string[] names)
    {
        return _employeeRepository.AddAsync(names.Select(name => EmployeeGenerator.Generate(name: name)), o => o.ImmediateConsistency());
    }

    private sealed class Tagged : IIdentity
    {
        public string Id { get; set; } = null!;
        public string[]? Tags { get; set; }
    }

    private sealed class TaggedIndex(IElasticConfiguration configuration) : Index<Tagged>(configuration, "tagged")
    {
        public override void ConfigureIndexMapping(TypeMappingDescriptor<Tagged> map)
        {
            map.Dynamic(DynamicMapping.False).Properties(p => p.SetupDefaults().Keyword(t => t.Tags));
        }
    }

    private sealed class TaggedRepository(IIndex index) : ElasticRepositoryBase<Tagged>(index);
}
