using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>What adds, saves and removes report, cache and notify when some or all documents fail.</summary>
public sealed class DocumentWriteTests : ElasticRepositoryTestBase
{
    private const string RejectedError = """{"type":"es_rejected_execution_exception","reason":"queue full"}""";
    private const string UnavailableError = """{"type":"unavailable_shards_exception","reason":"primary shard is not active"}""";

    private readonly FaultInjectingRequestInvoker _invoker;
    private readonly FaultInjectingElasticConfiguration _faultConfiguration;
    private readonly EmployeeRepository _repository;
    private readonly DailyLogEventRepository _logRepository;
    private readonly List<string?> _notified = [];

    public DocumentWriteTests(ITestOutputHelper output) : base(output)
    {
        _faultConfiguration = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        _invoker = _faultConfiguration.Invoker;
        _repository = new EmployeeRepository(_faultConfiguration);
        _logRepository = new DailyLogEventWithNoCachingRepository(_faultConfiguration);
        _repository.DocumentsChanged.AddSyncHandler((_, args) => _notified.AddRange(args.Documents.Select(d => d.Value.Name)));
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    public override ValueTask DisposeAsync()
    {
        _repository.Dispose();
        _logRepository.Dispose();
        return base.DisposeAsync();
    }

    [Theory]
    [InlineData(429, RejectedError)]
    [InlineData(503, UnavailableError)]
    public async Task WriteAsync_WhenSingleDocumentIsRejected_RetriesAndNotifiesOnce(int status, string error)
    {
        // Arrange
        string body = $$"""{"error":{{error}},"status":{{status}}}""";
        var employee = NewEmployee("added");

        // Act
        _invoker.Respond(HttpMethod.PUT, "/_doc/", status, body, count: 2);
        await _repository.AddAsync(employee);

        employee.Name = "saved";
        _invoker.Respond(HttpMethod.PUT, "/_doc/", status, body, count: 2);
        await _repository.SaveAsync(employee);
        string? savedName = (await _repository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Name;

        _invoker.Respond(HttpMethod.DELETE, "/_doc/", status, body, count: 2);
        await _repository.RemoveAsync(employee);

        // Assert
        Assert.Equal("saved", savedName);
        Assert.False(await _repository.ExistsAsync(employee.Id));
        Assert.Equal(["added", "saved", "saved"], _notified);
        Assert.Equal(6, _invoker.CountRequests(HttpMethod.PUT, "/_doc/"));
        Assert.Equal(3, _invoker.CountRequests(HttpMethod.DELETE, "/_doc/"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task WriteAsync_WhenAlwaysRejected_StopsAfterRetryCount(int retries)
    {
        // Arrange
        string body = $$"""{"error":{{RejectedError}},"status":429}""";
        var employee = await _repository.AddAsync(NewEmployee("one"));
        var other = await _repository.AddAsync(NewEmployee("two"));
        int putsBefore = _invoker.CountRequests(HttpMethod.PUT, "/_doc/");
        _notified.Clear();

        // Act
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 429, body, retries + 1);
        var single = await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee, o => o.Retry(retries)));

        _invoker.Respond(HttpMethod.POST, "/_bulk", 429, body, retries + 1);
        var bulk = await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync([employee, other], o => o.Retry(retries)));

        _invoker.Respond(HttpMethod.POST, "/_bulk", 429, body, retries + 1);
        await Assert.ThrowsAsync<DocumentException>(() => _repository.RemoveAsync([employee, other], o => o.Retry(retries)));

        // Assert
        Assert.Equal(retries + 1, _invoker.CountRequests(HttpMethod.PUT, "/_doc/") - putsBefore);
        Assert.Equal(2 * (retries + 1), _invoker.CountRequests(HttpMethod.POST, "/_bulk"));
        Assert.Contains("queue full", single.Message);
        Assert.Contains($"2 of 2 documents (ids: {employee.Id}, {other.Id})", bulk.Message);
        Assert.Empty(_notified);
        Assert.Equal(retries * 3, Log.LogEntries.Count(l => l.LogLevel is LogLevel.Warning && l.Message.Contains($"of {retries} in ")));
    }

    [Fact]
    public async Task SaveAsync_WhenGatewayReturns503_DoesNotRetry()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int putsBefore = _invoker.CountRequests(HttpMethod.PUT, "/_doc/");
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 503, "{}");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.PUT, "/_doc/") - putsBefore);
    }

    [Fact]
    public async Task SaveAsync_WhenRequestsAreSlow_StopsRetryingAfterTimeLimit()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int putsBefore = _invoker.CountRequests(HttpMethod.PUT, "/_doc/");
        _repository.TimeProvider = new SlowRequestTimeProvider(() => _invoker.CountRequests(HttpMethod.PUT, "/_doc/"), TimeSpan.FromSeconds(20));
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 503, $$"""{"error":{{UnavailableError}},"status":503}""", count: 11);

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee));
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.PUT, "/_doc/") - putsBefore);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SaveAsync_WhenAppliedButResponseIsLost_InvalidatesCache(bool bulk)
    {
        // Arrange
        var employee = NewEmployee("cached");
        employee.EmailAddress = "one@example.com";
        await _repository.AddAsync(employee, o => o.Cache());
        var other = await _repository.AddAsync(NewEmployee("other"));
        const string emailCacheKey = "Employee:email:one@example.com";
        Assert.True(await _cache.ExistsAsync(emailCacheKey));
        await ChangeInElasticsearchAsync(employee, "applied");
        _invoker.Respond(bulk ? HttpMethod.POST : HttpMethod.PUT, bulk ? "/_bulk" : "/_doc/", 504, "{}");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => bulk
            ? _repository.SaveAsync([employee, other])
            : _repository.SaveAsync(employee));

        // Assert
        Assert.Equal("applied", (await _repository.GetByIdAsync(employee.Id, o => o.Cache()))?.Name);
        Assert.False(await _cache.ExistsAsync(emailCacheKey));
    }

    [Fact]
    public async Task SaveAsync_WhenStoredDocumentIsNewer_InvalidatesCache()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("cached"), o => o.Cache());
        await ChangeInElasticsearchAsync(employee, "newer");

        // Act
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _repository.SaveAsync(employee));

        // Assert
        Assert.Equal("newer", (await _repository.GetByIdAsync(employee.Id, o => o.Cache()))?.Name);
    }

    [Theory]
    [InlineData(ChangeType.Added)]
    [InlineData(ChangeType.Saved)]
    [InlineData(ChangeType.Removed)]
    public async Task WriteAsync_WhenHandlerThrows_InvalidatesConflictedDocument(ChangeType changeType)
    {
        // Arrange
        var other = NewEmployee("other");
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(other);
        var conflicted = await _repository.AddAsync(NewEmployee("cached"), o => o.Cache());
        await ChangeInElasticsearchAsync(conflicted, "newer");
        _repository.DocumentsChanged.AddSyncHandler((_, _) => throw new InvalidOperationException());

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => changeType switch
        {
            ChangeType.Added => _repository.AddAsync([other, conflicted]),
            ChangeType.Saved => _repository.SaveAsync([other, conflicted]),
            _ => _repository.RemoveAsync([other, conflicted])
        });

        // Assert
        Assert.Equal("newer", (await _repository.GetByIdAsync(conflicted.Id, o => o.Cache()))?.Name);
    }

    [Fact]
    public async Task AddAsync_WhenAppliedButResponseIsLost_InvalidatesCachedMiss()
    {
        // Arrange
        var employee = NewEmployee("applied");
        employee.EmailAddress = "one@example.com";
        const string emailCacheKey = "Employee:email:one@example.com";
        Assert.Null((await _repository.GetByEmailAddressAsync(employee.EmailAddress)).Document);
        Assert.True(await _cache.ExistsAsync(emailCacheKey));
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 504, "{}");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync(employee));

        // Assert
        Assert.False(await _cache.ExistsAsync(emailCacheKey));
    }

    [Fact]
    public async Task RemoveAsync_WhenAppliedButResponseIsLost_InvalidatesCache()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("cached"), o => o.Cache());
        await _client.DeleteAsync<Employee>(employee.Id, d => d.Index(_configuration.Employees.Name), TestCancellationToken);
        _invoker.Respond(HttpMethod.DELETE, "/_doc/", 504, "{}");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _repository.RemoveAsync(employee));

        // Assert
        Assert.Null(await _repository.GetByIdAsync(employee.Id, o => o.Cache()));
    }

    [Theory]
    [InlineData(400, """{"type":"document_parsing_exception","reason":"failed to parse"}""", "1 Conflict, 1 Failed")]
    [InlineData(429, RejectedError, "1 Conflict, 1 Rejected")]
    public async Task AddAsync_WithDuplicateAndOtherFailure_ReportsTheOtherFailure(int status, string error, string counts)
    {
        // Arrange
        var duplicate = NewEmployee("duplicate");
        var failed = NewEmployee("failed");
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"create":{"_index":"employees","_id":"{{duplicate.Id}}","status":409,"error":{"type":"version_conflict_engine_exception","reason":"document already exists"} } },
              {"create":{"_index":"employees","_id":"{{failed.Id}}","status":{{status}},"error":{{error}} } }
            ]}
            """);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync([duplicate, failed], o => o.Retry(0)));

        // Assert
        Assert.Contains($"2 of 2 documents (ids: {duplicate.Id}, {failed.Id}): {counts}. [{status}]", exception.Message);
    }

    [Fact]
    public async Task AddAsync_WhenBulkIsPartlyRejected_ResendsOnlyRejectedDocuments()
    {
        // Arrange
        var written = NewEmployee("written");
        var first = NewEmployee("first");
        var second = NewEmployee("second");
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"create":{"_index":"employees","_id":"{{first.Id}}","status":429,"error":{{RejectedError}} } },
              {"create":{"_index":"employees","_id":"{{written.Id}}","status":201,"result":"created","_version":1,"_seq_no":7,"_primary_term":1 } },
              {"create":{"_index":"employees","_id":"{{second.Id}}","status":503,"error":{{UnavailableError}} } }
            ]}
            """);

        // Act
        await _repository.AddAsync([first, written, second], o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(["first", "written", "second"], _notified);
        Assert.Equal("1:7", written.Version);
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_bulk"));
        Assert.Equal(2, await _repository.CountAsync());
    }

    [Fact]
    public async Task AddAsync_WhenBulkResponseHasNoResults_Throws()
    {
        // Arrange
        Employee[] employees = [NewEmployee("one"), NewEmployee("two")];
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, "{}");

        // Act & Assert
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync(employees));
        Assert.Contains("0 results for 2 documents", exception.Message);
        Assert.Empty(_notified);
    }

    [Fact]
    public async Task AddAsync_WithSameIdTwice_ReportsOnlyTheWrittenDocument()
    {
        // Arrange
        var first = NewEmployee("first");
        var second = EmployeeGenerator.Generate(first.Id, "second");

        // Act
        await Assert.ThrowsAsync<DuplicateDocumentException>(() => _repository.AddAsync([first, second], o => o.Cache()));

        // Assert
        Assert.Equal(["first"], _notified);
        Assert.Equal("first", (await _repository.GetByIdAsync(first.Id, o => o.Cache()))?.Name);
        Assert.Null(second.Version);
    }

    [Fact]
    public async Task SaveAsync_WithSameIdTwice_ReportsOnlyTheWrittenDocument()
    {
        // Arrange
        var first = await _repository.AddAsync(NewEmployee("added"));
        var second = EmployeeGenerator.Generate(first.Id, "second");
        second.Version = first.Version;
        first.Name = "first";
        _notified.Clear();

        // Act
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _repository.SaveAsync([first, second], o => o.Cache()));

        // Assert
        Assert.Equal(["first"], _notified);
        Assert.Equal("first", (await _repository.GetByIdAsync(first.Id, o => o.Cache()))?.Name);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoveAsync_WithStaleDocument_ThrowsAndRemovesTheOthers(bool bulk)
    {
        // Arrange
        var stale = await _repository.AddAsync(NewEmployee("stale"));
        var current = await _repository.AddAsync(NewEmployee("current"));
        var changed = await _repository.GetByIdAsync(stale.Id);
        Assert.NotNull(changed);
        await _repository.SaveAsync(changed);
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<VersionConflictDocumentException>(() => bulk
            ? _repository.RemoveAsync([stale, current])
            : _repository.RemoveAsync(stale));

        // Assert
        Assert.Contains(stale.Id, exception.Message);
        Assert.True(await _repository.ExistsAsync(stale.Id));
        Assert.Equal(!bulk, await _repository.ExistsAsync(current.Id));
        Assert.Equal(bulk ? ["current"] : [], _notified);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains($"employees/{stale.Id} at version {stale.Version}"));

        await _repository.RemoveAsync(stale, o => o.SkipVersionCheck());
        Assert.False(await _repository.ExistsAsync(stale.Id));
    }

    [Fact]
    public async Task RemoveAsync_ByIdWithStaleCachedDocument_Removes()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"), o => o.Cache());
        using var otherCache = new InMemoryCacheClient();
        using var otherConfiguration = new MyAppElasticConfiguration(_workItemQueue, otherCache, _messageBus, Log);
        using var otherRepository = new EmployeeRepository(otherConfiguration);
        var changed = await otherRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(changed);
        await otherRepository.SaveAsync(changed);

        // Act
        await _repository.RemoveAsync(employee.Id);

        // Assert
        Assert.False(await _repository.ExistsAsync(employee.Id));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDocumentChangesAfterItWasRead_Removes()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"), o => o.ImmediateConsistency());
        _repository.DocumentsRemoving.AddHandler((_, _) => _repository.SaveAsync([employee]));

        // Act
        long removed = await _repository.RemoveAllAsync();

        // Assert
        Assert.Equal(1, removed);
        Assert.Equal("1:1", employee.Version);
        Assert.False(await _repository.ExistsAsync(employee.Id));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDeleteByQueryConflicts_RetriesOnlyDocumentsThatWereAndStillAreSelected()
    {
        // Arrange: search doesn't find the last three writes until a retry refreshes, so two documents conflict
        var logs = Enumerable.Range(1, 6).Select(_ => LogEventGenerator.Generate(companyId: "removed")).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        var response = await _client.Indices.PutSettingsAsync("daily-logevents-*", r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        await _logRepository.SaveAsync(logs[0]);
        logs[1].CompanyId = "kept";
        await _logRepository.SaveAsync(logs[1]);
        var added = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "removed"));
        int opened = _invoker.CountRequests(HttpMethod.POST, "/_pit");

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Company("removed"), o => o.Retry(1).PageLimit(2).SnapshotPagingLifetime(TimeSpan.FromMinutes(5)));

        // Assert
        var remaining = (await _logRepository.GetAllAsync(o => o.ImmediateConsistency())).Documents;
        Assert.Equal(5, removed);
        Assert.Equal(new[] { logs[1].Id, added.Id }.Order(), remaining.Select(l => l.Id).Order());
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_pit") - opened);
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.DELETE, "/_pit"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDocumentStopsMatchingDuringRetry_KeepsIt()
    {
        // Arrange: the save conflicts with the first pass
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "removed"), o => o.ImmediateConsistency());
        var response = await _client.Indices.PutSettingsAsync("daily-logevents-*", r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        await _logRepository.SaveAsync(log);
        _logRepository.AfterQuery.AddHandler(async (_, _) =>
        {
            log.CompanyId = "kept";
            await _logRepository.SaveAsync(log, o => o.ImmediateConsistency());
        });

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Company("removed"));

        // Assert
        Assert.Equal(0, removed);
        Assert.True(await _logRepository.ExistsAsync(log.Id));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenPointInTimeIsGoneBeforeRetry_LogsUnresolvedConflicts()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        var pointInTime = await _client.OpenPointInTimeAsync("daily-logevents-*", p => p.KeepAlive("1m"), TestCancellationToken);
        await _client.ClosePointInTimeAsync(p => p.Id(pointInTime.Id), TestCancellationToken);
        _invoker.Respond(HttpMethod.POST, "/_pit", 200, $$"""{"id":"{{pointInTime.Id}}"}""");
        _invoker.Respond(HttpMethod.POST, "/_delete_by_query", 200, """{"took":1,"timed_out":false,"total":3,"deleted":2,"version_conflicts":1,"failures":[]}""");

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(3));

        // Assert
        Assert.Equal(2, removed);
        Assert.Equal(1, await _logRepository.CountAsync(o => o.ImmediateConsistency()));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains("1 unresolved version conflicts"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDeleteByQueryFailsForOneIndex_NotifiesAndThrows()
    {
        // Arrange
        var logs = new List<LogEvent> { LogEventGenerator.Generate(), LogEventGenerator.Generate(ObjectId.GenerateNewId(DateTime.UtcNow.AddDays(-1)).ToString(), date: DateTimeOffset.UtcNow.AddDays(-1)) };
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        string index = (await _client.GetAsync<LogEvent>(logs[1].Id, g => g.Index(_configuration.DailyLogEvents.GetIndex(logs[1])), TestCancellationToken)).Index;
        var response = await _client.Indices.PutSettingsAsync(index, r => r.Settings(s => s.Blocks(b => b.Write(true))), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        var changeTypes = new List<ChangeType>();
        _logRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) => changeTypes.Add(args.Message.ChangeType));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(o => o.ImmediateConsistency()));

        // Assert
        Assert.Contains("Error removing documents", exception.Message);
        Assert.Contains(ChangeType.Removed, changeTypes);
        Assert.Equal(1, await _logRepository.CountAsync());
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.DELETE, "/_pit"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WithDeleteByQuery_KeepsDocumentsHiddenByFilters(bool useConfigureQuery)
    {
        // Arrange
        using var repository = new FilteredLogEventRepository(_faultConfiguration, useConfigureQuery);
        var hidden = await repository.AddAsync(LogEventGenerator.Generate(companyId: "other tenant"), o => o.ImmediateConsistency());
        await repository.AddAsync(LogEventGenerator.Generate(companyId: "tenant"), o => o.ImmediateConsistency());

        // Act
        long removed = await repository.RemoveAllAsync();

        // Assert
        Assert.Equal(1, removed);
        Assert.True(await repository.ExistsAsync(hidden.Id));
    }

    [Fact]
    public async Task RemoveAsync_WhenAlreadyGoneOrNeverRead_Succeeds()
    {
        // Arrange
        var gone = await _repository.AddAsync(NewEmployee("gone"));
        var alsoGone = await _repository.AddAsync(NewEmployee("also gone"));
        var stored = await _repository.AddAsync(NewEmployee("stored"));
        await _repository.RemoveAsync(new Ids(gone.Id, alsoGone.Id));

        // Act
        await _repository.RemoveAsync(gone);
        await _repository.RemoveAsync([gone, alsoGone]);
        await _repository.RemoveAsync(new Employee { Id = stored.Id });

        // Assert
        Assert.False(await _repository.ExistsAsync(stored.Id));
    }

    [Fact]
    public async Task SaveAsync_WithVersionCheckOption_ChecksOnlyWhenTrue()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        employee.Version = "1:9999";

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _repository.SaveAsync(employee, o => o.VersionCheck(true)));
        await _repository.SaveAsync(employee, o => o.VersionCheck(false));
    }

    [Fact]
    public async Task WriteAsync_WhenIndexHasNoSequenceNumbers_Throws()
    {
        // Arrange: what Elasticsearch returns for an index with index.disable_sequence_numbers
        var fromWrite = NewEmployee("one");
        fromWrite.Version = "0:-2";
        var fromOtherIndex = NewEmployee("two");
        fromOtherIndex.Version = "1:1";
        _invoker.Respond(HttpMethod.PUT, $"/_doc/{fromOtherIndex.Id}", 400, """{"error":{"type":"o_c_c_not_supported_exception","reason":"not supported"},"status":400}""");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.SaveAsync(fromWrite));
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.SaveAsync([fromWrite, fromOtherIndex]));
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.SaveAsync(fromOtherIndex));
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.RemoveAsync(fromWrite));
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.RemoveAsync([fromWrite, fromOtherIndex]));
        Assert.Empty(_notified);

        await _repository.SaveAsync(fromWrite, o => o.SkipVersionCheck());
        fromWrite.Version = "0:-2";
        await _repository.RemoveAsync(fromWrite, o => o.SkipVersionCheck());
        Assert.Equal(["one", "one"], _notified);
    }

    [Fact]
    public async Task PatchAsync_WhenVersionCannotBeChecked_DoesNotRetry()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int attempts = 0;
        void Fail(Employee _)
        {
            attempts++;
            throw new DocumentVersioningNotSupportedException();
        }

        // Act & Assert
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => _repository.PatchAsync(employee.Id, new ActionPatch<Employee>(Fail)));
        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task AddAsync_WhenDisposedWhileWaitingToRetry_ReportsWhatWasWritten()
    {
        // Arrange
        var written = NewEmployee("written");
        var rejected = NewEmployee("rejected");
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"create":{"_index":"employees","_id":"{{written.Id}}","status":201,"result":"created","_version":1,"_seq_no":7,"_primary_term":1 } },
              {"create":{"_index":"employees","_id":"{{rejected.Id}}","status":429,"error":{{RejectedError}} } }
            ]}
            """);
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 429, $$"""{"error":{{RejectedError}},"status":429}""", count: 10);

        // Act
        var add = _repository.AddAsync([written, rejected]);
        while (_invoker.CountRequests(HttpMethod.PUT, "/_doc/") is 0 && !add.IsCompleted)
            await Task.Delay(5, TestCancellationToken);
        _repository.Dispose();

        // Assert
        var exception = await Assert.ThrowsAsync<DocumentException>(() => add);
        Assert.Contains($"1 of 2 documents (ids: {rejected.Id})", exception.Message);
        Assert.Equal(["written"], _notified);
        Assert.InRange(_invoker.CountRequests(HttpMethod.PUT, "/_doc/"), 1, 9);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAsync_WhenAlwaysRejected_MakesOneAttemptPlusRetryCount(bool useActionPatch)
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int writesBefore = _invoker.CountRequests(HttpMethod.POST, "/_bulk");
        _invoker.Respond(HttpMethod.POST, "/_bulk", 429, $$"""{"error":{{RejectedError}},"status":429}""", count: 10);
        IPatchOperation patch = useActionPatch
            ? new ActionPatch<Employee>(e => e.Name = "patched")
            : new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "name", Value = "patched" }));

        // Act
        await Assert.ThrowsAnyAsync<Exception>(() => _repository.PatchAsync(employee.Id, patch, o => o.Retry(1)));

        // Assert
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_bulk") - writesBefore);
    }

    [Fact]
    public void GetWriteRetryDelay_ForAnyRetry_StaysWithinCap()
    {
        double[] caps = [50, 100, 200, 400, 800, 1600, 2000, 2000, 2000, 2000];
        for (int retry = 1; retry <= caps.Length; retry++)
        {
            double cap = caps[retry - 1];
            double[] delays = Enumerable.Range(0, 200).Select(_ => ElasticRepositoryBase<Employee>.GetWriteRetryDelay(retry).TotalMilliseconds).ToArray();

            Assert.All(delays, d => Assert.InRange(d, cap / 2, cap));
            Assert.True(delays.Max() - delays.Min() > cap / 10, "Delays should be spread out");
        }
    }

    private static Employee NewEmployee(string name) => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), name);

    /// <summary>Changes the stored document without the repository, like another process or a write whose response got lost.</summary>
    private async Task ChangeInElasticsearchAsync(Employee employee, string name)
    {
        var changed = EmployeeGenerator.Generate(employee.Id, name);
        var response = await _client.IndexAsync(changed, i => i.Index(_configuration.Employees.Name).Id(changed.Id), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }

    /// <summary>A clock on which every request takes <paramref name="requestDuration"/>.</summary>
    private sealed class SlowRequestTimeProvider(Func<int> countRequests, TimeSpan requestDuration) : TimeProvider
    {
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => countRequests() * requestDuration.Ticks;
    }
}
