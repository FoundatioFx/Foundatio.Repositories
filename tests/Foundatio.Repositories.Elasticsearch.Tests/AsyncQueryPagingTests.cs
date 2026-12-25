using System;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.AsyncSearch;
using Elastic.Clients.Elasticsearch.Core.Search;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Options;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class AsyncQueryPagingTests : ElasticRepositoryTestBase
{
    // Runs for a few hundred milliseconds over the documents that AddEmployeesAsync creates.
    private static readonly ScriptQuery _slowFilter = new(new Script { Source = "long total = 0; for (int i = 0; i < 900000; i++) { total += (i % 7) * (i % 13) } return total > 0" });
    private static readonly TimeSpan _longWait = TimeSpan.FromSeconds(30);

    private readonly EmployeeRepository _employeeRepository;

    public AsyncQueryPagingTests(ITestOutputHelper output) : base(output)
    {
        _employeeRepository = new EmployeeRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task NextPageAsync_WithAsyncQueryId_ThrowsInvalidOperationException()
    {
        // Arrange
        await AddEmployeesAsync();
        var running = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(150).AsyncQuery(TimeSpan.Zero));
        Assert.True(running.IsAsyncQueryRunning());

        var results = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(150).AsyncQueryId(running.GetAsyncQueryId()!, _longWait));
        Assert.Equal(150, results.Documents.Count);
        Assert.True(results.HasMore);

        // Act & Assert
        await Assert.ThrowsAsync<InvalidOperationException>(() => results.NextPageAsync());

        // The token starts a query for the remaining documents.
        var next = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(150).AsyncQuery(_longWait).SearchAfterToken(results.GetSearchAfterToken(), _serializer));
        Assert.Equal(50, next.Documents.Count);
        Assert.Empty(next.Documents.Select(d => d.Id).Intersect(results.Documents.Select(d => d.Id)));
    }

    [Fact]
    public async Task NextPageAsync_WithAsyncQueryAndSnapshotPaging_ThrowsInvalidOperationException()
    {
        // Arrange
        await AddEmployeesAsync(3);
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SnapshotPaging().AsyncQuery(_longWait));
        Assert.True(results.HasMore);

        // Act & Assert
        await Assert.ThrowsAsync<InvalidOperationException>(() => results.NextPageAsync());
    }

    [Theory]
    [InlineData(null)]
    [InlineData(SearchAfterPagingMode.Live)]
    [InlineData(SearchAfterPagingMode.PointInTime)]
    public async Task NextPageAsync_WhenAsyncQueryIsStillRunning_ThrowsAndCanBeRetried(SearchAfterPagingMode? mode)
    {
        // Arrange
        await AddEmployeesAsync();
        var results = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o =>
        {
            o.PageLimit(150).AsyncQuery(_longWait);
            return mode.HasValue ? o.SearchAfterPaging(mode.Value) : o;
        });
        var firstPageIds = results.Documents.Select(d => d.Id).ToList();
        Assert.Equal(150, firstPageIds.Count);

        var waitTime = TimeSpan.Zero;
        string? queryId = null;
        _employeeRepository.BeforeQuery.AddHandler((_, args) =>
        {
            args.Options.AsyncQueryWaitTime(waitTime);
            return Task.CompletedTask;
        });
        _employeeRepository.AfterQuery.AddHandler((_, args) =>
        {
            queryId ??= args.Result.GetAsyncQueryId();
            return Task.CompletedTask;
        });

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => results.NextPageAsync());
        waitTime = _longWait;

        // Assert
        Assert.NotNull(queryId);
        Assert.Contains(queryId, exception.Message);

        Assert.True(await results.NextPageAsync());
        Assert.Equal(50, results.Documents.Count);
        Assert.Empty(results.Documents.Select(d => d.Id).Intersect(firstPageIds));
        Assert.Equal(2, results.Page);
    }

    [Fact]
    public async Task BatchProcessAsync_WhenAsyncQueryIsStillRunning_ThrowsAndClosesPointInTime()
    {
        // Arrange
        await AddEmployeesAsync();
        string? pointInTimeId = null;
        _employeeRepository.AfterQuery.AddHandler((_, args) =>
        {
            pointInTimeId ??= args.Result.GetPointInTimeId();
            return Task.CompletedTask;
        });

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.BatchProcessAsync(q => q.ElasticFilter(_slowFilter), _ => Task.FromResult(true),
            o => o.SearchAfterPaging(SearchAfterPagingMode.PointInTime).AsyncQuery(TimeSpan.Zero)));

        // Assert
        Assert.NotNull(pointInTimeId);
        Assert.False(await _employeeRepository.ClosePointInTimeAsync(pointInTimeId));
    }

    [Fact]
    public async Task BatchProcessAsync_WithIdOfRunningAsyncQuery_ThrowsUntilQueryCompletes()
    {
        // Arrange
        await AddEmployeesAsync();
        var running = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(200).AsyncQuery(TimeSpan.Zero));
        string queryId = running.GetAsyncQueryId()!;

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.BatchProcessAsync(q => q.ElasticFilter(_slowFilter), _ => Task.FromResult(true), o => o.PageLimit(200).AsyncQueryId(queryId, TimeSpan.Zero)));
        Assert.Equal(200, await _employeeRepository.BatchProcessAsync(q => q.ElasticFilter(_slowFilter), _ => Task.FromResult(true), o => o.PageLimit(200).AsyncQueryId(queryId, _longWait)));
    }

    [Fact]
    public async Task FindAsync_WithPointInTimeAndRunningAsyncQuery_ReturnsPointInTimeId()
    {
        // Arrange
        await AddEmployeesAsync();

        // Act
        var running = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(200).SearchAfterPaging(SearchAfterPagingMode.PointInTime).AsyncQuery(TimeSpan.Zero));
        var results = await _employeeRepository.FindAsync(q => q.ElasticFilter(_slowFilter), o => o.PageLimit(200).AsyncQueryId(running.GetAsyncQueryId()!, _longWait));

        // Assert
        Assert.True(running.IsAsyncQueryRunning());
        Assert.NotNull(running.GetPointInTimeId());
        Assert.Equal(200, results.Documents.Count);
        Assert.True(await _employeeRepository.ClosePointInTimeAsync(results));
    }

    [Fact]
    public async Task FindAsync_WithIdOfAsyncQueryOnMissingIndex_ReturnsEmptyResults()
    {
        // Arrange
        string queryId = await SubmitFailingQueryAsync(new SubmitAsyncSearchRequest("missing-index"));

        // Act
        var results = await _employeeRepository.FindAsync(q => q, o => o.AsyncQueryId(queryId));
        var count = await _employeeRepository.CountAsync(q => q, o => o.AsyncQueryId(queryId));

        // Assert
        Assert.Empty(results.Documents);
        Assert.False(results.HasMore);
        Assert.Equal(0, count.Total);
    }

    [Fact]
    public async Task FindAsync_WithIdOfAsyncQueryOnExpiredPointInTime_ThrowsDocumentException()
    {
        // Arrange
        await AddEmployeesAsync(1);
        var pointInTime = await _client.OpenPointInTimeAsync(_configuration.Employees.Name, p => p.KeepAlive("1m"), TestCancellationToken);
        Assert.True(await _employeeRepository.ClosePointInTimeAsync(pointInTime.Id));
        string queryId = await SubmitFailingQueryAsync(new SubmitAsyncSearchRequest { Pit = new PointInTimeReference(pointInTime.Id!) });

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.FindAsync(q => q, o => o.AsyncQueryId(queryId)));
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.CountAsync(q => q, o => o.AsyncQueryId(queryId)));
    }

    private async Task<string> SubmitFailingQueryAsync(SubmitAsyncSearchRequest request)
    {
        request.KeepOnCompletion = true;
        request.WaitForCompletionTimeout = _longWait;
        var response = await _client.AsyncSearch.SubmitAsync<Employee>(request, TestCancellationToken);
        Assert.Equal(404, response.ApiCallDetails.HttpStatusCode);
        Assert.NotNull(response.Id);
        return response.Id;
    }

    private Task AddEmployeesAsync(int count = 200)
    {
        return _employeeRepository.AddAsync(Enumerable.Range(0, count).Select(i => EmployeeGenerator.Generate(name: $"Employee {i}")).ToList(), o => o.ImmediateConsistency());
    }
}
