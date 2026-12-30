using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Serializer;
using Foundatio.Utility;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class DailyRepositoryTests : ElasticRepositoryTestBase
{
    private readonly IFileAccessHistoryRepository _fileAccessHistoryRepository;

    public DailyRepositoryTests(ITestOutputHelper output) : base(output)
    {
        _fileAccessHistoryRepository = new FileAccessHistoryRepository(_configuration.DailyFileAccessHistory);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task AddAsyncWithCustomDateIndex()
    {
        var utcNow = new DateTime(2023, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var history = await _fileAccessHistoryRepository.AddAsync(new FileAccessHistory { Path = "path1", AccessedDateUtc = utcNow }, o => o.ImmediateConsistency());
        Assert.NotNull(history);
        Assert.NotNull(history.Id);

        var result = await _fileAccessHistoryRepository.FindOneAsync(f => f.Id(history.Id));
        Assert.Equal("file-access-history-daily-v1-2023.01.01", result.Data.GetString("index"));
    }

    [Fact]
    public async Task AddAsyncWithCurrentDateViaDocumentsAdding()
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(2023, 02, 1, 0, 0, 0, TimeSpan.Zero));

        try
        {
            // NOTE: This has to be async handler as there is no way to remove a sync handler.
            _fileAccessHistoryRepository.DocumentsAdding.AddHandler(OnDocumentsAdding);

            var history = await _fileAccessHistoryRepository.AddAsync(new FileAccessHistory { Path = "path2" }, o => o.ImmediateConsistency());
            Assert.NotNull(history);
            Assert.NotNull(history.Id);

            var result = await _fileAccessHistoryRepository.FindOneAsync(f => f.Id(history.Id));
            Assert.Equal("file-access-history-daily-v1-2023.02.01", result.Data.GetString("index"));
        }
        finally
        {
            _fileAccessHistoryRepository.DocumentsAdding.RemoveHandler(OnDocumentsAdding);
        }
    }

    private Task OnDocumentsAdding(object sender, DocumentsEventArgs<FileAccessHistory> arg)
    {
        foreach (var document in arg.Documents)
        {
            if (document.AccessedDateUtc == DateTime.MinValue || document.AccessedDateUtc > _configuration.TimeProvider.GetUtcNow().UtcDateTime)
                document.AccessedDateUtc = _configuration.TimeProvider.GetUtcNow().UtcDateTime;
        }

        return Task.CompletedTask;
    }

    [Fact]
    public async Task BatchProcessAsync_WithSameIdInMultipleIndexes_ProcessesEveryDocument()
    {
        // Arrange
        await AddWithSameIdAsync("id1", "path1", "path2", "path3");
        var paths = new List<string>();

        // Act
        await _fileAccessHistoryRepository.BatchProcessAsync(q => q, results =>
        {
            paths.AddRange(results.Documents.Select(d => d.Path));
            return Task.FromResult(true);
        }, o => o.PageLimit(2));

        // Assert
        Assert.Equal(["path1", "path2", "path3"], paths);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsync_WithSameIdInMultipleIndexes_PagesInBothDirections(bool plainSerializer)
    {
        // Arrange
        // A serializer without the repository defaults decodes the cursor values as JsonElement.
        var serializer = plainSerializer ? new SystemTextJsonSerializer(new JsonSerializerOptions()) : _configuration.Serializer;
        await AddWithSameIdAsync("id1", "path1", "path2", "path3");
        var first = await _fileAccessHistoryRepository.FindAsync(q => q, o => o.PageLimit(2).SearchAfterPaging());

        // Act
        var second = await _fileAccessHistoryRepository.FindAsync(q => q, o => o.PageLimit(2).SearchAfterToken(first.GetSearchAfterToken(), serializer));
        var previous = await _fileAccessHistoryRepository.FindAsync(q => q, o => o.PageLimit(2).SearchBeforeToken(second.GetSearchBeforeToken(), serializer));

        // Assert
        Assert.Equal("path3", Assert.Single(second.Documents).Path);
        Assert.Equal(["path1", "path2"], previous.Documents.Select(d => d.Path));
    }

    [Fact]
    public async Task FindAsync_WithLiveCursorAndPointInTime_ReturnsNextDocuments()
    {
        // Arrange
        await AddWithSameIdAsync("id1", "path1", "path2", "path3");
        var first = await _fileAccessHistoryRepository.FindAsync(q => q, o => o.PageLimit(2).SearchAfterPaging());

        // Act
        var results = await _fileAccessHistoryRepository.FindAsync(q => q, o => o.SearchAfterPaging(SearchAfterPagingMode.PointInTime).SearchAfterToken(first.GetSearchAfterToken(), _configuration.Serializer));

        // Assert
        Assert.Equal("path3", Assert.Single(results.Documents).Path);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsync_WithCursorThatOnlyContainsId_ReturnsOtherIds(bool searchBefore)
    {
        // Arrange
        await AddWithSameIdAsync("id1", "path1");
        await AddWithSameIdAsync("id2", "path2");

        // Act
        var results = await _fileAccessHistoryRepository.FindAsync(q => q, o => searchBefore ? o.SearchBefore("id2") : o.SearchAfter("id1"));

        // Assert
        Assert.Equal(searchBefore ? "path1" : "path2", Assert.Single(results.Documents).Path);
    }

    [Fact]
    public async Task CanAddAsync()
    {
        var history = await _fileAccessHistoryRepository.AddAsync(new FileAccessHistory { AccessedDateUtc = DateTime.UtcNow });
        Assert.NotNull(history);
        Assert.NotNull(history.Id);
    }

    [Fact]
    public async Task AddAsyncConcurrentUpdates()
    {
        // The outer loop divides the iterations into 5 batches, each representing a different day offset.
        // Within each batch, the inner Parallel.ForEachAsync loop performs 10 concurrent updates.
        // This structure ensures controlled concurrency while simulating updates across multiple days.
        for (int index = 0; index < 5; index++)
        {
            await Parallel.ForEachAsync(Enumerable.Range(0, 10), async (_, _) =>
            {
                var history = await _fileAccessHistoryRepository.AddAsync(new FileAccessHistory { AccessedDateUtc = DateTime.UtcNow.AddDays(index) });
                Assert.NotNull(history);
                Assert.NotNull(history.Id);
            });
        }
    }

    private Task AddWithSameIdAsync(string id, params string[] paths)
    {
        var utcDate = new DateTime(2023, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        return _fileAccessHistoryRepository.AddAsync(paths.Select((path, index) => new FileAccessHistory { Id = id, Path = path, AccessedDateUtc = utcDate.AddMonths(index) }), o => o.ImmediateConsistency());
    }
}
