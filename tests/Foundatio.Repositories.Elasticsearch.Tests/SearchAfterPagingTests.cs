using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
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

    [Theory]
    [InlineData(5)]
    [InlineData(100)]
    public async Task FindAsync_WithScrollIdAndDifferentPageLimit_ReturnsEveryDocument(int pageLimit)
    {
        // Arrange
        // Elasticsearch keeps the page size of the request that opened the scroll.
        string[] names = Enumerable.Range(0, 25).Select(i => $"Employee {i}").ToArray();
        await AddEmployeesAsync(names);
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(12).SnapshotPaging());
        var pagedNames = results.Documents.Select(d => d.Name).ToList();

        // Act
        while (results.HasMore)
        {
            results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(pageLimit).SnapshotPagingScrollId(results));
            pagedNames.AddRange(results.Documents.Select(d => d.Name));
        }

        // Assert
        Assert.Equal(names.Order(), pagedNames.Order());
        Assert.False(await ClearScrollAsync(results.GetScrollId()));
    }

    [Fact]
    public async Task FindAsync_WithScrollIdOfFinishedScroll_ReturnsEmptyResults()
    {
        // Arrange
        await AddEmployeesAsync("Aaron");
        var results = await _employeeRepository.FindAsync(q => q, o => o.SnapshotPaging());
        Assert.Single(results.Documents);
        Assert.False(results.HasMore);

        // Act
        results = await _employeeRepository.FindAsync(q => q, o => o.SnapshotPagingScrollId(results));

        // Assert
        Assert.Empty(results.Documents);
        Assert.False(results.HasMore);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NextPageAsync_WithExpiredScroll_ThrowsDocumentException(bool continueByScrollId)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SnapshotPaging());
        if (continueByScrollId)
            results = await _employeeRepository.FindAsync(q => q, o => o.SnapshotPagingScrollId(results));

        Assert.True(await ClearScrollAsync(results.GetScrollId()));

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());
    }

    [Fact]
    public async Task NextPageAsync_WithScrollAndDeletedIndex_ThrowsAndClearsScroll()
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

        await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());

        // Assert
        // The remaining index has already moved to its next page, so continuing this scroll would skip documents.
        Assert.False(await ClearScrollAsync(results.GetScrollId()));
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

    [Theory]
    [InlineData(SearchAfterPagingMode.Live)]
    [InlineData(SearchAfterPagingMode.PointInTime)]
    public async Task FindAsync_WhenQueryTimesOutWhilePaging_ThrowsDocumentException(SearchAfterPagingMode mode)
    {
        // Arrange
        // Elasticsearch checks the timeout against a clock that it updates every 200ms, so the query has to run longer than that.
        await AddEmployeesAsync(Enumerable.Range(0, 500).Select(i => $"Employee {i}").ToArray());
        var slowFilter = new ScriptQuery(new Script { Source = "long total = 0; for (int i = 0; i < 900000; i++) { total += (i % 7) * (i % 13) } return total > 0" });

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.FindAsync(q => q.ElasticFilter(slowFilter), o => o.Timeout(TimeSpan.FromMilliseconds(1)).SearchAfterPaging(mode)));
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NextPageAsync_WithExpiredPointInTime_ThrowsDocumentException(bool asyncQuery)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        var results = await _employeeRepository.FindAsync(q => q, o =>
        {
            o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime);
            return asyncQuery ? o.AsyncQuery(TimeSpan.FromSeconds(10)) : o;
        });
        Assert.True(results.HasMore);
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

    [Theory]
    [InlineData(SearchAfterPagingMode.Live)]
    [InlineData(SearchAfterPagingMode.PointInTime)]
    public async Task BatchProcessAsync_WithSearchBefore_ProcessesEveryEarlierDocumentOnce(SearchAfterPagingMode mode)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie", "Daniel", "Eric", "Frank");
        var page = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(5).SearchAfterPaging());
        Assert.True(await page.NextPageAsync());
        string? beforeFrank = page.GetSearchBeforeToken();
        var names = new List<string?>();

        // Act
        long processed = await _employeeRepository.BatchProcessAsync(q => q.SortAscending(e => e.Name), results =>
        {
            names.AddRange(results.Documents.Select(d => d.Name));
            return Task.FromResult(true);
        }, o => o.PageLimit(2).SearchAfterPaging(mode).SearchBeforeToken(beforeFrank, _serializer));

        // Assert
        Assert.Equal(["Daniel", "Eric", "Blake", "Charlie", "Aaron"], names);
        Assert.Equal(5, processed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoveAllAsync_WithSearchBeforeAndTypedSort_KeepsLaterDocuments(bool scriptSort)
    {
        // Arrange
        // The query hands the same sort to every page.
        SortOptions sort = scriptSort
            ? new ScriptSort { Type = ScriptSortType.Number, Script = new Script { Source = "doc['age'].value" } }
            : new GeoDistanceSort { Field = Infer.Field<Employee>(e => e.Location), Location = [GeoLocation.Text("0,0")] };
        IRepositoryQuery<Employee> CreateQuery() => new RepositoryQuery<Employee>().AddCollectionOptionValue<IRepositoryQuery<Employee>, SortOptions>(SortQueryExtensions.SortsKey, sort);

        await _employeeRepository.AddAsync(Enumerable.Range(1, 8).Select(i => EmployeeGenerator.Generate(name: $"Employee {i}", age: i, location: $"0,{i}")), o => o.ImmediateConsistency());
        var page = await _employeeRepository.FindAsync(CreateQuery(), new CommandOptions<Employee>().PageLimit(5).SearchAfterPaging());
        Assert.True(await page.NextPageAsync());
        Assert.Equal("Employee 6", page.Documents.First().Name);
        string? beforeSixth = page.GetSearchBeforeToken();

        // Reading the documents first, instead of deleting by query, requires a listener.
        _employeeRepository.DocumentsRemoved.AddHandler((_, _) => Task.CompletedTask);

        // Act
        long removed = await _employeeRepository.RemoveAllAsync(CreateQuery(), new CommandOptions<Employee>().PageLimit(2).SearchBeforeToken(beforeSixth, _serializer).ImmediateConsistency());

        // Assert
        Assert.Equal(5, removed);
        var remaining = await _employeeRepository.GetAllAsync();
        Assert.Equal(["Employee 6", "Employee 7", "Employee 8"], remaining.Documents.Select(d => d.Name).Order());
    }

    [Theory]
    [InlineData(null)]
    [InlineData(SearchAfterPagingMode.Live)]
    [InlineData(SearchAfterPagingMode.PointInTime)]
    public async Task FindAsync_WithOptionsOfFinishedPaging_StartsAtFirstPage(SearchAfterPagingMode? mode)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var query = new RepositoryQuery<Employee>().SortAscending(e => e.Name);
        var options = new CommandOptions<Employee>().PageLimit(2);
        if (mode.HasValue)
            options.SearchAfterPaging(mode.Value);

        var results = await _employeeRepository.FindAsync(query, options);
        Assert.True(await results.NextPageAsync());
        Assert.False(await results.NextPageAsync());

        // Act
        results = await _employeeRepository.FindAsync(query, options);

        // Assert
        Assert.Equal(["Aaron", "Blake"], results.Documents.Select(d => d.Name));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(SearchAfterPagingMode.Live)]
    [InlineData(SearchAfterPagingMode.PointInTime)]
    public async Task NextPageAsync_AfterFailedPage_ReturnsSamePage(SearchAfterPagingMode? mode)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var results = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => mode.HasValue ? o.PageLimit(1).SearchAfterPaging(mode.Value) : o.PageLimit(1));
        bool shouldFail = true;
        _employeeRepository.BeforeQuery.AddHandler((_, _) =>
        {
            if (!shouldFail)
                return Task.CompletedTask;

            shouldFail = false;
            throw new InvalidOperationException("BeforeQuery failed");
        });
        await Assert.ThrowsAnyAsync<Exception>(() => results.NextPageAsync());

        // Act
        Assert.True(await results.NextPageAsync());

        // Assert
        Assert.Equal("Blake", Assert.Single(results.Documents).Name);
        Assert.Equal(2, results.Page);
        Assert.True(await results.NextPageAsync());
        Assert.Equal("Charlie", Assert.Single(results.Documents).Name);
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(false, SearchAfterPagingMode.Live)]
    [InlineData(false, SearchAfterPagingMode.PointInTime)]
    public async Task NextPageAsync_WhenCallerChangesOptions_ReturnsRemainingPages(bool snapshot, SearchAfterPagingMode? mode)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie", "Dana");
        var options = new CommandOptions<Employee>().PageLimit(1);
        if (snapshot)
            options.SnapshotPaging();
        if (mode.HasValue)
            options.SearchAfterPaging(mode.Value);

        var results = await _employeeRepository.FindAsync(new RepositoryQuery<Employee>().SortAscending(e => e.Name), options);
        var names = results.Documents.Select(d => d.Name).ToList();

        // Act
        options.PageLimit(3).SearchAfterPaging(false);
        while (await results.NextPageAsync())
            names.AddRange(results.Documents.Select(d => d.Name));

        // Assert
        Assert.Equal(["Aaron", "Blake", "Charlie", "Dana"], names);
    }

    [Fact]
    public async Task NextPageAsync_WhenCallerReusesOptions_DoesNotCloseCallerPointInTime()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        var response = await _client.OpenPointInTimeAsync(_configuration.Employees.Name, p => p.KeepAlive("1m"), TestCancellationToken);
        var options = new CommandOptions<Employee>().PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(response.Id);
        var results = await _employeeRepository.FindAsync(new RepositoryQuery<Employee>(), options);
        var reused = await _employeeRepository.FindAsync(new RepositoryQuery<Employee>(), options.PointInTimeId(null));
        await _employeeRepository.ClosePointInTimeAsync(reused);

        // Act
        Assert.True(await results.NextPageAsync());
        Assert.False(await results.NextPageAsync());

        // Assert
        Assert.True(await _employeeRepository.ClosePointInTimeAsync(response.Id));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(SearchAfterPagingMode.Live)]
    public async Task FindAsync_WithCacheAfterPaging_ReturnsFirstPage(SearchAfterPagingMode? mode)
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");
        var query = new RepositoryQuery<Employee>().SortAscending(e => e.Name);
        var options = new CommandOptions<Employee>().PageLimit(1).Cache("employees");
        if (mode.HasValue)
            options.SearchAfterPaging(mode.Value);

        var results = await _employeeRepository.FindAsync(query, options);
        Assert.True(await results.NextPageAsync());

        // Act
        var cachedResults = await _employeeRepository.FindAsync(query, options);

        // Assert
        Assert.Equal("Aaron", Assert.Single(cachedResults.Documents).Name);
        Assert.Equal(1, cachedResults.Page);
        Assert.Equal(2, cachedResults.Total);

        Assert.True(await cachedResults.NextPageAsync());
        Assert.Equal("Blake", Assert.Single(cachedResults.Documents).Name);

        cachedResults = await _employeeRepository.FindAsync(query, options);
        Assert.Equal("Aaron", Assert.Single(cachedResults.Documents).Name);
        Assert.True(cachedResults.HasMore);
    }

    [Fact]
    public async Task NextPageAsync_WhenCallerChangesOptionsOfCachedResults_ReturnsNextPage()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie", "Dana");
        var query = new RepositoryQuery<Employee>().SortAscending(e => e.Name);
        var options = new CommandOptions<Employee>().PageLimit(1).Cache("employees");
        await _employeeRepository.FindAsync(query, options);
        var results = await _employeeRepository.FindAsync(query, options);

        // Act
        options.PageLimit(3);
        Assert.True(await results.NextPageAsync());

        // Assert
        Assert.Equal("Blake", Assert.Single(results.Documents).Name);
    }

    [Fact]
    public async Task BatchProcessAsync_WithReusedOptions_ProcessesEveryDocumentAgain()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var options = new CommandOptions<Employee>().PageLimit(1);
        await _employeeRepository.BatchProcessAsync(new RepositoryQuery<Employee>(), _ => Task.FromResult(true), options);

        // Act
        long processed = await _employeeRepository.BatchProcessAsync(new RepositoryQuery<Employee>(), _ => Task.FromResult(true), options);

        // Assert
        Assert.Equal(3, processed);
    }

    [Fact]
    public async Task FindAsync_WithPointInTimeAndSnapshotLifetime_ClosesPointInTimeAfterFullLastPage()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake");

        // Act
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime).SnapshotPagingLifetime(TimeSpan.FromMinutes(5)));

        // Assert
        Assert.Equal(2, results.Documents.Count);
        Assert.False(results.HasMore);
        Assert.False(await _employeeRepository.ClosePointInTimeAsync(results.GetPointInTimeId()!));
    }

    [Fact]
    public async Task FindAsync_WithTwoCursors_UsesLastOne()
    {
        // Arrange
        await AddEmployeesAsync("Aaron", "Blake", "Charlie");
        var page = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchAfterPaging());
        Assert.True(await page.NextPageAsync());
        string? before = page.GetSearchBeforeToken();
        string? after = page.GetSearchAfterToken();

        // Act
        var previous = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchAfterToken(after, _serializer).SearchBeforeToken(before, _serializer));
        var next = await _employeeRepository.FindAsync(q => q.SortAscending(e => e.Name), o => o.PageLimit(1).SearchBeforeToken(before, _serializer).SearchAfterToken(after, _serializer));

        // Assert
        Assert.Equal("Aaron", Assert.Single(previous.Documents).Name);
        Assert.Equal("Charlie", Assert.Single(next.Documents).Name);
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

    [Theory]
    [InlineData(null, SortMode.Min)]
    [InlineData(SortOrder.Asc, SortMode.Min)]
    [InlineData(SortOrder.Desc, SortMode.Max)]
    public void ReverseOrder_WithGeoDistance_KeepsComparedPoint(SortOrder? order, SortMode expected)
    {
        // Arrange
        var sort = new SortOptions { GeoDistance = new GeoDistanceSort { Field = "location", Location = [], Order = order } };

        // Act
        sort.ReverseOrder();

        // Assert
        Assert.Equal(order is SortOrder.Desc ? SortOrder.Asc : SortOrder.Desc, sort.GeoDistance!.Order);
        Assert.Equal(expected, sort.GeoDistance.Mode);
    }

    [Theory]
    [InlineData(null, SortMode.Min)]
    [InlineData(SortOrder.Asc, SortMode.Min)]
    [InlineData(SortOrder.Desc, SortMode.Max)]
    public void ReverseOrder_WithScript_KeepsComparedValue(SortOrder? order, SortMode expected)
    {
        // Arrange
        var sort = new SortOptions { Script = new ScriptSort { Script = new Script { Source = "0" }, Order = order } };

        // Act
        sort.ReverseOrder();

        // Assert
        Assert.Equal(order is SortOrder.Desc ? SortOrder.Asc : SortOrder.Desc, sort.Script!.Order);
        Assert.Equal(expected, sort.Script.Mode);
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
