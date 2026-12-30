using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Parsers;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>What adds, saves and removes report, cache and notify when some or all documents fail.</summary>
public sealed class DocumentWriteTests : ElasticRepositoryTestBase
{
    private const string RejectedError = """{"type":"es_rejected_execution_exception","reason":"queue full"}""";
    private const string UnavailableError = """{"type":"unavailable_shards_exception","reason":"primary shard is not active"}""";

    private readonly FaultInjectingElasticConfiguration _faultConfiguration;
    private readonly FaultInjectingRequestInvoker _invoker;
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

    [Theory]
    [InlineData(ChangeType.Added, 1)]
    [InlineData(ChangeType.Saved, 1)]
    [InlineData(ChangeType.Removed, 1)]
    [InlineData(ChangeType.Added, 2)]
    [InlineData(ChangeType.Saved, 2)]
    [InlineData(ChangeType.Removed, 2)]
    public async Task WriteAsync_WhenIndexIsBlockedForAMoment_Succeeds(ChangeType changeType, int count)
    {
        // Arrange
        var employees = Enumerable.Range(0, count).Select(_ => NewEmployee("one")).ToList();
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(employees);
        await BlockWritesAsync(true);

        // Act
        var write = changeType switch
        {
            ChangeType.Added => _repository.AddAsync(employees),
            ChangeType.Saved => _repository.SaveAsync(employees, o => o.SkipVersionCheck()),
            _ => _repository.RemoveAsync(employees, o => o.SkipVersionCheck())
        };
        await Task.Delay(500, TestCancellationToken);
        Assert.False(write.IsCompleted);
        await BlockWritesAsync(false);
        await write;

        // Assert
        Assert.Equal(changeType is ChangeType.Removed ? 0 : count, (await _repository.GetByIdsAsync(new Ids(employees.Select(e => e.Id)), o => o.Cache(false))).Count);
    }

    [Theory]
    [InlineData(ChangeType.Saved, 1)]
    [InlineData(ChangeType.Removed, 1)]
    [InlineData(ChangeType.Saved, 2)]
    [InlineData(ChangeType.Removed, 2)]
    public async Task WriteAsync_WhenReindexReplacesTheBlockedIndex_KeepsTheNewerChange(ChangeType changeType, int count)
    {
        // Arrange
        await _client.Indices.DeleteAsync(_configuration.Employees.Name, TestCancellationToken);
        var oldIndex = new VersionedEmployeeIndex(_faultConfiguration, 1);
        var newIndex = new VersionedEmployeeIndex(_faultConfiguration, 2);
        await using AsyncDisposableAction _ = new(async () =>
        {
            await oldIndex.DeleteAsync();
            await newIndex.DeleteAsync();
        });
        await oldIndex.ConfigureAsync();
        using var repository = new EmployeeRepository(oldIndex);
        var employees = Enumerable.Range(0, count).Select(_ => NewEmployee("newer")).ToList();
        await repository.AddAsync(employees);
        var ids = new Ids(employees.Select(e => e.Id));
        var staleEmployees = await repository.GetByIdsAsync(ids, o => o.Cache(false));
        await repository.SaveAsync(employees, o => o.ImmediateConsistency());
        await BlockWritesAsync(true, oldIndex.VersionedName);

        // Act: sequence numbers start again in the new index, so there the newer documents get the versions of the stale ones
        var write = changeType is ChangeType.Saved ? repository.SaveAsync(staleEmployees) : repository.RemoveAsync(staleEmployees);
        await newIndex.ConfigureAsync();
        var reindex = await _client.ReindexAsync(r => r.Source(s => s.Indices(oldIndex.VersionedName)).Dest(d => d.Index(newIndex.VersionedName)), TestCancellationToken);
        Assert.Equal(count, reindex.Created);
        var alias = await _client.Indices.UpdateAliasesAsync(a => a.Actions(
            s => s.Remove(r => r.Index(oldIndex.VersionedName).Alias(oldIndex.Name)),
            s => s.Add(r => r.Index(newIndex.VersionedName).Alias(newIndex.Name))), TestCancellationToken);
        Assert.True(alias.IsValidResponse, alias.DebugInformation);
        var exception = await Assert.ThrowsAsync<DocumentException>(() => write);

        // Assert
        Assert.Contains("index write (api)", exception.Message);
        var stored = await repository.GetByIdsAsync(ids, o => o.Cache(false));
        Assert.Equal(staleEmployees.Select(e => e.Version).Order(), stored.Select(e => e.Version).Order());
        Assert.Equal(employees.Select(e => e.UpdatedUtc).Order(), stored.Select(e => e.UpdatedUtc).Order());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task SaveAsync_WhenIndexStaysBlocked_ThrowsAfterRetries(int count)
    {
        // Arrange
        var employees = Enumerable.Range(0, count).Select(_ => NewEmployee("one")).ToList();
        await _repository.AddAsync(employees);
        await BlockWritesAsync(true);
        string path = count is 1 ? "/_doc/" : "/_bulk";
        var method = count is 1 ? HttpMethod.PUT : HttpMethod.POST;
        int requests = _invoker.CountRequests(method, path);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employees, o => o.SkipVersionCheck().Retry(2)));

        // Assert
        Assert.Contains("index write (api)", exception.Message);
        Assert.Equal(3, _invoker.CountRequests(method, path) - requests);
    }

    [Theory]
    [InlineData("security_exception", "action [indices:data/write/index] is unauthorized for user [app]")]
    [InlineData("cluster_block_exception", "index [employees] blocked by: [FORBIDDEN/5/index read-only (api)];")]
    public async Task SaveAsync_WhenForbidden_DoesNotRetry(string type, string reason)
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 403, $$"""{"error":{"type":"{{type}}","reason":"{{reason}}"},"status":403}""");
        int requests = _invoker.CountRequests(HttpMethod.PUT, "/_doc/");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.PUT, "/_doc/") - requests);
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

    [Theory]
    [InlineData(20)]
    [InlineData(60)]
    public async Task SaveAsync_WhenRequestsAreSlow_RetriesOnceThenStopsAtTimeLimit(int secondsPerRequest)
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int putsBefore = _invoker.CountRequests(HttpMethod.PUT, "/_doc/");
        _repository.TimeProvider = new SlowRequestTimeProvider(() => _invoker.CountRequests(HttpMethod.PUT, "/_doc/"), TimeSpan.FromSeconds(secondsPerRequest));
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 503, $$"""{"error":{{UnavailableError}},"status":503}""", count: 11);

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee));
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.PUT, "/_doc/") - putsBefore);
    }

    [Fact]
    public async Task AddAsync_WhenPrimaryShardIsUnavailableForAMinute_AddsAll()
    {
        // Arrange: Elasticsearch waits a minute for the shard before it answers
        Employee[] employees = [NewEmployee("one"), NewEmployee("two")];
        _repository.TimeProvider = new SlowRequestTimeProvider(() => _invoker.CountRequests(HttpMethod.POST, "/_bulk"), TimeSpan.FromMinutes(1));
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":60000,"items":[
              {"create":{"_index":"employees","_id":"{{employees[0].Id}}","status":503,"error":{{UnavailableError}} } },
              {"create":{"_index":"employees","_id":"{{employees[1].Id}}","status":503,"error":{{UnavailableError}} } }
            ]}
            """);

        // Act
        await _repository.AddAsync(employees);

        // Assert
        Assert.Equal(["one", "two"], _notified);
    }

    [Fact]
    public async Task AddAsync_WhenNotFoundHasNoErrorBody_Throws()
    {
        // Arrange
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 404, "{}");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync(NewEmployee("one")));
        Assert.Empty(_notified);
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

    [Fact]
    public async Task SaveAsync_WhenRejected_KeepsCachedDocument()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("cached"), o => o.Cache());
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 429, $$"""{"error":{{RejectedError}},"status":429}""");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _repository.SaveAsync(employee, o => o.Retry(0)));

        // Assert
        Assert.True(await _cache.ExistsAsync($"Employee:{employee.Id}"));
    }

    [Theory]
    [InlineData(ChangeType.Added)]
    [InlineData(ChangeType.Saved)]
    [InlineData(ChangeType.Removed)]
    public async Task WriteAsync_WhenCacheFailsAfterConflict_ReportsTheConflictAndTheWrittenDocument(ChangeType changeType)
    {
        // Arrange
        var other = NewEmployee("other");
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(other);
        var conflicted = await _repository.AddAsync(NewEmployee("conflicted"));
        await ChangeInElasticsearchAsync(conflicted, "newer");
        using var repository = new FailedWriteRepository(_configuration, _ => throw new InvalidOperationException("Cache is down"));
        repository.DocumentsChanged.AddSyncHandler((_, args) => _notified.AddRange(args.Documents.Select(d => d.Value.Name)));
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAnyAsync<DocumentException>(() => changeType switch
        {
            ChangeType.Added => repository.AddAsync([other, conflicted]),
            ChangeType.Saved => repository.SaveAsync([other, conflicted]),
            _ => repository.RemoveAsync([other, conflicted])
        });

        // Assert
        Assert.IsType(changeType is ChangeType.Added ? typeof(DuplicateDocumentException) : typeof(VersionConflictDocumentException), exception);
        Assert.Equal(["other"], _notified);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains("Cache is down"));
    }

    [Fact]
    public async Task SaveAsync_WithOriginalsAndConflict_PassesEachOriginalOnce()
    {
        // Arrange
        var saved = await _repository.AddAsync(NewEmployee("old"));
        var conflicted = await _repository.AddAsync(NewEmployee("cached"));
        await ChangeInElasticsearchAsync(conflicted, "newer");
        saved.Name = "saved";
        conflicted.Name = "conflicted";
        List<(string?, string?)> savedNames = [];
        List<(string?, string?)> failedNames = [];
        using var repository = new FailedWriteRepository(_configuration, documents => failedNames.AddRange(documents.Select(d => (d.Value.Name, d.Original?.Name))));
        repository.DocumentsSaved.AddSyncHandler((_, args) => savedNames.AddRange(args.Documents.Select(d => (d.Value.Name, d.Original?.Name))));

        // Act
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.SaveAsync([saved, conflicted], o => o.Originals()));

        // Assert
        Assert.Equal([("saved", "old")], savedNames);
        Assert.Equal([("conflicted", "newer")], failedNames);
    }

    [Theory]
    [InlineData(ChangeType.Added, 1)]
    [InlineData(ChangeType.Saved, 1)]
    [InlineData(ChangeType.Removed, 1)]
    [InlineData(ChangeType.Added, 2)]
    [InlineData(ChangeType.Saved, 2)]
    [InlineData(ChangeType.Removed, 2)]
    public async Task WriteAsync_WhenConnectionDropsInTheAnswer_InvalidatesTheCache(ChangeType changeType, int count)
    {
        // Arrange
        var employees = Enumerable.Range(0, count).Select(_ => NewEmployee("old")).ToList();
        if (changeType is ChangeType.Added)
            await _cache.SetAsync($"Employee:{employees[0].Id}", new List<FindHit<Employee>> { new(employees[0].Id, null, 0) });
        else
            await _repository.AddAsync(employees, o => o.Cache());
        employees.ForEach(e => e.Name = "new");
        _notified.Clear();
        if (count is 1)
            _invoker.DropResponse(changeType is ChangeType.Removed ? HttpMethod.DELETE : HttpMethod.PUT, "/_doc/");
        else
            _invoker.DropResponse(HttpMethod.POST, "/_bulk");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => changeType switch
        {
            ChangeType.Added => _repository.AddAsync(employees),
            ChangeType.Saved => _repository.SaveAsync(employees),
            _ => _repository.RemoveAsync(employees)
        });

        // Assert
        Assert.Empty(_notified);
        Assert.False(await _cache.ExistsAsync($"Employee:{employees[0].Id}"));
    }

    [Fact]
    public async Task AddAsync_WhenConnectionDropsDuringARetry_ReportsTheDocumentsAlreadyAdded()
    {
        // Arrange
        Employee[] employees = [NewEmployee("one"), NewEmployee("two")];
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"create":{"_index":"employees","_id":"{{employees[0].Id}}","status":201,"_seq_no":0,"_primary_term":1} },
              {"create":{"_index":"employees","_id":"{{employees[1].Id}}","status":429,"error":{{RejectedError}} } }
            ]}
            """);
        _invoker.DropResponse(HttpMethod.PUT, "/_doc/");

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync(employees));

        // Assert
        Assert.Contains($"1 of 2 documents (ids: {employees[1].Id})", exception.Message);
        Assert.Equal(["one"], _notified);
    }

    [Theory]
    [InlineData(ChangeType.Added)]
    [InlineData(ChangeType.Saved)]
    [InlineData(ChangeType.Removed)]
    public async Task WriteAsync_WhenCacheFails_RaisesTheEventsAndThrows(ChangeType changeType)
    {
        // Arrange
        var employee = NewEmployee("one");
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(employee);
        using var repository = new FailingCacheRepository(_configuration);
        List<string> events = [];
        repository.DocumentsAdded.AddSyncHandler((_, _) => events.Add("Added"));
        repository.DocumentsSaved.AddSyncHandler((_, _) => events.Add("Saved"));
        repository.DocumentsRemoved.AddSyncHandler((_, _) => events.Add("Removed"));
        repository.DocumentsChanged.AddSyncHandler((_, args) => events.Add($"Changed {args.ChangeType}"));

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => changeType switch
        {
            ChangeType.Added => repository.AddAsync(employee),
            ChangeType.Saved => repository.SaveAsync(employee),
            _ => repository.RemoveAsync(employee)
        });

        // Assert
        Assert.Equal("Cache is down", exception.Message);
        Assert.Equal([$"{changeType}", $"Changed {changeType}"], events);
    }

    [Theory]
    [InlineData(ChangeType.Added)]
    [InlineData(ChangeType.Saved)]
    [InlineData(ChangeType.Removed)]
    public async Task WriteAsync_WhenHandlerThrowsAfterConflict_ReportsTheConflict(ChangeType changeType)
    {
        // Arrange
        var other = NewEmployee("other");
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(other);
        var conflicted = await _repository.AddAsync(NewEmployee("cached"), o => o.Cache());
        await ChangeInElasticsearchAsync(conflicted, "newer");
        _repository.DocumentsChanged.AddSyncHandler((_, _) => throw new InvalidOperationException("Handler failed"));

        // Act
        var exception = await Assert.ThrowsAnyAsync<DocumentException>(() => changeType switch
        {
            ChangeType.Added => _repository.AddAsync([other, conflicted]),
            ChangeType.Saved => _repository.SaveAsync([other, conflicted]),
            _ => _repository.RemoveAsync([other, conflicted])
        });

        // Assert
        Assert.IsType(changeType is ChangeType.Added ? typeof(DuplicateDocumentException) : typeof(VersionConflictDocumentException), exception);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains("Handler failed"));
        Assert.Equal("newer", (await _repository.GetByIdAsync(conflicted.Id, o => o.Cache()))?.Name);
    }

    [Theory]
    [InlineData(ChangeType.Added)]
    [InlineData(ChangeType.Saved)]
    [InlineData(ChangeType.Removed)]
    public async Task WriteAsync_WhenHandlerThrows_ClearsTheCacheFirst(ChangeType changeType)
    {
        // Arrange
        var employee = NewEmployee("old");
        employee.EmailAddress = "one@example.com";
        if (changeType is not ChangeType.Added)
            await _repository.AddAsync(employee, o => o.Cache());

        // Caches a miss before the add, and the old document otherwise.
        await _repository.GetByEmailAddressAsync(employee.EmailAddress);
        const string emailCacheKey = "Employee:email:one@example.com";
        Assert.True(await _cache.ExistsAsync(emailCacheKey));
        _repository.DocumentsAdded.AddSyncHandler((_, _) => throw new InvalidOperationException());
        _repository.DocumentsSaved.AddSyncHandler((_, _) => throw new InvalidOperationException());
        _repository.DocumentsRemoved.AddSyncHandler((_, _) => throw new InvalidOperationException());
        employee.Name = "new";

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => changeType switch
        {
            ChangeType.Added => _repository.AddAsync(employee),
            ChangeType.Saved => _repository.SaveAsync(employee),
            _ => _repository.RemoveAsync(employee)
        });

        // Assert
        Assert.False(await _cache.ExistsAsync(emailCacheKey));
        Assert.Equal(changeType is ChangeType.Removed ? null : "new", (await _repository.GetByIdAsync(employee.Id, o => o.Cache()))?.Name);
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
        // Arrange: search doesn't find these writes until a retry refreshes, so four documents conflict. The retry
        // finds three of them and the added one, on two pages
        var logs = Enumerable.Range(1, 6).Select(_ => LogEventGenerator.Generate(companyId: "removed")).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        await _logRepository.SaveAsync(logs.Skip(2).Take(3).ToList());
        logs[1].CompanyId = "kept";
        await _logRepository.SaveAsync(logs[1]);
        var added = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "removed", date: logs[0].Date));
        int opened = _invoker.CountRequests(HttpMethod.POST, "/_pit");

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Company("removed"), o => o.Retry(1).PageLimit(2).SnapshotPagingLifetime(TimeSpan.FromMinutes(5)));

        // Assert
        var remaining = (await _logRepository.GetAllAsync(o => o.ImmediateConsistency())).Documents;
        Assert.Equal(5, removed);
        Assert.Equal(new[] { logs[1].Id, added.Id }.Order(), remaining.Select(l => l.Id).Order());
        Assert.Equal(3, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_pit") - opened);
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.DELETE, "/_pit"));
    }

    [Fact]
    public async Task RemoveAllAsync_WithRuntimeFieldAndConflicts_RetriesOnlyDocumentsThatASearchFinds()
    {
        // Arrange: every document conflicts with the first pass
        var logs = new[] { "first", "second", "third" }.Select(message => LogEventGenerator.Generate(message: message, date: DateTimeOffset.UtcNow)).ToList();
        await AddThenSaveUnsearchableAsync(logs);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.RuntimeField("message").FilterExpression("message:(first OR third)"), o => o.Retry(1).PageLimit(1));

        // Assert
        Assert.Equal(2, removed);
        Assert.Equal("second", Assert.Single((await _logRepository.GetAllAsync(o => o.ImmediateConsistency())).Documents).Message);
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDocumentsAreAddedDuringRetry_Ends()
    {
        // Arrange: the first document conflicts, and each page of the retry adds two more
        await AddThenSaveUnsearchableAsync([LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)]);
        int added = 0;
        _logRepository.BeforeQuery.AddHandler(async (_, _) =>
        {
            if (added < 100 && _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query") > 0)
                added += (await _client.BulkAsync(b => b.Index(_configuration.DailyLogEvents.GetIndex(DateTimeOffset.UtcNow)).Refresh(Refresh.True).IndexMany([LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString()), LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString())]), TestCancellationToken)).Items.Count;
        });

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(1).PageLimit(1));

        // Assert
        Assert.Equal(1, removed);
        Assert.InRange(added, 2, 99);
    }

    [Theory]
    [InlineData(true, 10)]
    [InlineData(false, 7)]
    public async Task RemoveAllAsync_WithDeleteByQueryAfterSave_RefreshesOnlyWithImmediateConsistency(bool useImmediateConsistency, int expected)
    {
        // Arrange
        var logs = Enumerable.Range(1, 10).Select(_ => LogEventGenerator.Generate()).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        await _logRepository.SaveAsync(logs.Take(3).ToList());

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(0).Consistency(useImmediateConsistency ? Consistency.Immediate : Consistency.Eventual));

        // Assert
        Assert.Equal(expected, removed);
        Assert.Equal(useImmediateConsistency ? 1 : 0, _invoker.CountRequests(HttpMethod.POST, "/_refresh"));
    }

    [Fact]
    public async Task RemoveAllAsync_WithImmediateConsistencyAndMissingDailyIndex_RemovesDocumentSavedJustBefore()
    {
        // Arrange: there is no index for yesterday
        var today = DateTimeOffset.UtcNow;
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(date: today), o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        await _logRepository.SaveAsync(log);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Index(today.UtcDateTime.AddDays(-1), today.UtcDateTime), o => o.Retry(0).ImmediateConsistency());

        // Assert
        Assert.Equal(1, removed);
    }

    [Fact]
    public async Task RemoveAllAsync_WithNullQuery_ThrowsAndKeepsDocuments()
    {
        // Arrange
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.RemoveAllAsync((IRepositoryQuery)null!));
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.RemoveAllAsync((RepositoryQueryDescriptor<LogEvent>)null!));
        Assert.True(await _logRepository.ExistsAsync(log.Id));
    }

    [Fact]
    public async Task BatchProcessAsync_WithNullQuery_Throws()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        static Task<bool> ProcessAsync(FindResults<LogEvent> _) => throw new InvalidOperationException("No document was selected.");

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.BatchProcessAsync((IRepositoryQuery)null!, ProcessAsync));
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.BatchProcessAsync((RepositoryQueryDescriptor<LogEvent>)null!, ProcessAsync));
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.BatchProcessAsAsync<LogEvent>((IRepositoryQuery)null!, ProcessAsync));
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _logRepository.BatchProcessAsAsync<LogEvent>((RepositoryQueryDescriptor<LogEvent>)null!, ProcessAsync));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDocumentStopsMatchingDuringRetry_KeepsIt()
    {
        // Arrange: the save conflicts with the first pass
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "removed"), o => o.ImmediateConsistency());
        await DisableRefreshAsync();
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
    public async Task RemoveAllAsync_WithRuntimeFieldWhenFoundDocumentStopsMatching_KeepsIt()
    {
        // Arrange: the search still finds the old version
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "removed"), o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        bool isFound = false;
        _logRepository.AfterQuery.AddHandler(async (_, _) =>
        {
            if (isFound)
                return;

            isFound = true;
            log.CompanyId = "kept";
            await _logRepository.SaveAsync(log);
        });

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Company("removed").RuntimeField("runtime", ElasticRuntimeFieldType.Keyword));

        // Assert
        Assert.True(isFound);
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
        _invoker.Respond(HttpMethod.POST, "/_delete_by_query", 200, """{"task":"n:1"}""");
        _invoker.RespondWithTask(isCompleted: true, total: 3, deleted: 2, conflicts: 1);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(3));

        // Assert
        Assert.Equal(2, removed);
        Assert.Equal(1, await _logRepository.CountAsync(o => o.ImmediateConsistency()));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains("1 unresolved version conflicts"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenConnectionDropsDuringDeleteByQuery_ThrowsAndDoesNotDeleteAgain()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.DropResponse(HttpMethod.POST, "/_delete_by_query");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(q => q));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.DELETE, "/_pit"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDeleteByQueryFailsForOneIndex_NotifiesAndThrows()
    {
        // Arrange
        var logs = new List<LogEvent> { LogEventGenerator.Generate(date: DateTimeOffset.UtcNow), LogEventGenerator.Generate(ObjectId.GenerateNewId(DateTime.UtcNow.AddDays(-1)).ToString(), date: DateTimeOffset.UtcNow.AddDays(-1)) };
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        string index = (await _client.GetAsync<LogEvent>(logs[1].Id, g => g.Index(_configuration.DailyLogEvents.GetIndex(logs[1])), TestCancellationToken)).Index;
        var response = await _client.Indices.PutSettingsAsync(index, r => r.Settings(s => s.Blocks(b => b.Write(true))), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        var changeTypes = new List<ChangeType>();
        _logRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) =>
        {
            changeTypes.Add(args.Message.ChangeType);
            throw new NotSupportedException();
        });

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(o => o.ImmediateConsistency()));

        // Assert
        Assert.Contains("Error removing documents", exception.Message);
        Assert.Contains(ChangeType.Removed, changeTypes);
        Assert.Equal(1, await _logRepository.CountAsync());
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.DELETE, "/_pit"));
    }

    [Fact]
    public async Task RemoveAllAsync_WithRuntimeFieldWhenIdAlsoExistsWithRouting_RemovesOnlyTheMatch()
    {
        // Arrange: only the document without routing matches, and another shard has one with the same ID
        var log = LogEventGenerator.Generate("7", companyId: "removed", date: DateTimeOffset.UtcNow);
        var routedLog = LogEventGenerator.Generate("7", companyId: "kept", date: DateTimeOffset.UtcNow);
        string index = await CreateLogIndexAsync(shards: 2);
        Assert.True((await _client.IndexAsync(log, i => i.Index(index).Id(log.Id).Refresh(Refresh.True), TestCancellationToken)).IsValidResponse);
        Assert.True((await _client.IndexAsync(routedLog, i => i.Index(index).Id(routedLog.Id).Routing("4").Refresh(Refresh.True), TestCancellationToken)).IsValidResponse);
        Assert.Equal(2, await _logRepository.CountAsync());

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q.Company("removed").RuntimeField("runtime", ElasticRuntimeFieldType.Keyword), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, removed);
        Assert.Equal("4", Assert.Single((await _logRepository.FindAsync(q => q)).Hits).Routing);
    }

    [Theory]
    [InlineData("7")]
    [InlineData(null)]
    public async Task RemoveAllAsync_WhenRetryFindsTheIdUnderAnotherParent_KeepsThatDocument(string? initialRouting)
    {
        // Arrange: the document conflicts, and then another shard gets one with the same ID
        var log = LogEventGenerator.Generate("7", date: DateTimeOffset.UtcNow);
        string index = await CreateLogIndexAsync(shards: 2);
        async Task IndexAsync(string? routing, Refresh refresh)
        {
            Assert.True((await _client.IndexAsync(log, i => i.Index(index).Id(log.Id).Routing(routing!).Refresh(refresh), TestCancellationToken)).IsValidResponse);
        }

        await IndexAsync(initialRouting, Refresh.True);
        await DisableRefreshAsync();
        await IndexAsync(initialRouting, Refresh.False);
        bool isAdded = false;
        _logRepository.BeforeQuery.AddHandler(async (_, _) =>
        {
            if (isAdded || _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query") is 0)
                return;

            isAdded = true;
            await IndexAsync("4", Refresh.True);
        });

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(1));

        // Assert
        Assert.True(isAdded);
        Assert.Equal(1, removed);
        Assert.Equal("4", Assert.Single((await _logRepository.FindAsync(q => q, o => o.ImmediateConsistency())).Hits).Routing);
    }

    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 4)]
    public async Task RemoveAllAsync_WhenManyChildrenConflict_RemovesThemInSmallRequests(bool useRuntimeField, int expectedRequests)
    {
        // Arrange: each document has its own routing, and one query can't match thousands of them. With a runtime field, the first pass has to match them too
        var logs = Enumerable.Range(0, 600).Select(_ => LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), date: DateTimeOffset.UtcNow)).ToList();
        string index = await CreateLogIndexAsync();
        async Task IndexAsync(Refresh refresh)
        {
            var response = await _client.BulkAsync(b => b.Index(index).Refresh(refresh).IndexMany(logs, (o, l) => o.Id(l.Id).Routing(l.Id)), TestCancellationToken);
            Assert.False(response.Errors, response.DebugInformation);
        }

        await IndexAsync(Refresh.True);
        await DisableRefreshAsync();
        await IndexAsync(Refresh.False);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => useRuntimeField ? q.RuntimeField("runtime", ElasticRuntimeFieldType.Keyword) : q, o => o.Retry(1).PageLimit(1000));

        // Assert
        Assert.Equal(600, removed);
        Assert.Equal(expectedRequests, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
    }

    [Fact]
    public async Task RemoveAllAsync_WithRoutedChildrenOnSeveralShards_RemovesAll()
    {
        // Arrange
        var index = _faultConfiguration.ParentChild;
        await _client.Indices.DeleteAsync(index.VersionedName, TestCancellationToken);
        var response = await _client.Indices.CreateAsync(index.VersionedName, c =>
        {
            index.ConfigureIndex(c);
            c.Settings(s => s.NumberOfShards(5).NumberOfReplicas(0)).AddAlias(index.Name, new Alias());
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        using var parentRepository = new ParentRepository(_faultConfiguration);
        using var repository = new ChildRepository(_faultConfiguration, hasParent: true);
        var parent = await parentRepository.AddAsync(ParentGenerator.Generate(ObjectId.GenerateNewId().ToString()));
        await repository.AddAsync(Enumerable.Range(0, 20).Select(_ => ChildGenerator.Generate(ObjectId.GenerateNewId().ToString(), parent.Id)).ToList(), o => o.ImmediateConsistency());

        // Act
        long removed = await repository.RemoveAllAsync(q => q, o => o.PageLimit(15));

        // Assert
        Assert.Equal(20, removed);
        Assert.Equal(0, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task RemoveAllAsync_WithCacheAndIdsFromAnotherDay_RemovesAll(int count)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var date = DateTimeOffset.UtcNow.AddDays(-4);
        await repository.AddAsync(Enumerable.Range(0, count).Select(_ => LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), date: date)).ToList(), o => o.ImmediateConsistency());

        // Act
        long removed = await repository.RemoveAllAsync(q => q);

        // Assert
        Assert.Equal(count, removed);
        Assert.Equal(0, await repository.CountAsync(o => o.ImmediateConsistency()));
        Assert.False((await _client.Indices.ExistsAsync(_configuration.DailyLogEvents.GetIndex(DateTimeOffset.UtcNow), TestCancellationToken)).Exists);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoveAllAsync_WithCacheWhenQueryNamesAnIndex_RemovesTheDocumentThere(bool useBeforeQuery)
    {
        // Arrange: the alias of this day points to version 1, and version 2 has the same document
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var log = await repository.AddAsync(LogEventGenerator.Generate(date: DateTimeOffset.UtcNow), o => o.ImmediateConsistency());
        string index = await CreateLogIndexAsync(version: 2);
        Assert.True((await _client.IndexAsync(log, i => i.Index(index).Refresh(Refresh.True), TestCancellationToken)).IsValidResponse);
        if (useBeforeQuery)
            repository.BeforeQuery.AddSyncHandler((_, args) => args.Query.Index(index));

        // Act
        long removed = await repository.RemoveAllAsync(q => useBeforeQuery ? q : q.Index(index));

        // Assert
        Assert.Equal(1, removed);
        Assert.False((await _client.GetAsync<LogEvent>(log.Id, g => g.Index(index), TestCancellationToken)).Found);
        Assert.True((await _client.GetAsync<LogEvent>(log.Id, g => g.Index(_configuration.DailyLogEvents.GetIndex(log)), TestCancellationToken)).Found);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task RemoveAllAsync_WithCacheWhenDatedAliasIsMissing_Throws(int count)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(Enumerable.Range(0, count).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList(), o => o.ImmediateConsistency());
        string alias = _configuration.DailyLogEvents.GetIndex(DateTimeOffset.UtcNow);
        Assert.True((await _client.Indices.DeleteAliasAsync("daily-logevents-v1-*", alias, TestCancellationToken)).IsValidResponse);
        repository.DocumentsRemoved.AddSyncHandler((_, args) => _notified.AddRange(args.Documents.Select(d => d.Id)));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAllAsync(q => q));

        // Assert
        Assert.Contains($"[{alias}]", exception.Message);
        Assert.Empty(_notified);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task RemoveAllAsync_WithCacheWhenDocumentIsRemovedMeanwhile_DoesNotCountIt(int count)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var logs = Enumerable.Range(0, count).Select(_ => LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), date: DateTimeOffset.UtcNow)).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        repository.DocumentsRemoving.AddHandler(async (_, _) => await _client.DeleteAsync(_configuration.DailyLogEvents.GetIndex(logs[0]), logs[0].Id, TestCancellationToken));

        // Act & Assert
        Assert.Equal(count - 1, await repository.RemoveAllAsync(q => q));
    }

    [Fact]
    public async Task RemoveAllAsync_WithCacheWhenPagesFail_RemovesTheOthersAndThrowsOnce()
    {
        // Arrange: each document has its own page
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var logs = Enumerable.Range(0, 5).Select(i => DateTimeOffset.UtcNow.AddDays(i - 5)).Select(d => LogEventGenerator.Generate(ObjectId.GenerateNewId(d.UtcDateTime).ToString(), date: d)).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        foreach (int i in (int[])[0, 2])
            _invoker.Respond(HttpMethod.DELETE, logs[i].Id, 400, """{"error":{"type":"illegal_argument_exception","reason":"failed"},"status":400}""");
        var removedIds = new List<string>();
        repository.DocumentsRemoved.AddSyncHandler((_, args) => removedIds.AddRange(args.Documents.Select(d => d.Id)));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(1).Retry(0)));

        // Assert
        Assert.StartsWith($"Error removing 2 of 5 documents (ids: {logs[0].Id}, {logs[2].Id})", exception.Message);
        Assert.Equal([logs[1].Id, logs[3].Id, logs[4].Id], removedIds);
        Assert.Equal(2, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Fact]
    public async Task RemoveAllAsync_WithCacheWhenConnectionDrops_ReportsThatPageAndRemovesTheOthers()
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(Enumerable.Range(0, 3).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList(), o => o.ImmediateConsistency());
        _invoker.DropResponse(HttpMethod.DELETE, "/_doc/");

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(1)));

        // Assert
        Assert.StartsWith("Error removing 1 of 3 documents", exception.Message);
        Assert.Equal(3, _invoker.CountRequests(HttpMethod.DELETE, "/_doc/"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WhenHandlerPassesOptionsToAnotherRepository_RemovesBoth(bool removesBefore)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        var employee = await _repository.AddAsync(NewEmployee("one"));
        if (removesBefore)
            repository.DocumentsRemoving.AddHandler((_, args) => _repository.RemoveAsync(employee.Id, args.Options));
        else
            repository.DocumentsRemoved.AddHandler((_, args) => _repository.RemoveAsync(employee.Id, args.Options));

        // Act
        long removed = await repository.RemoveAllAsync(q => q);

        // Assert
        Assert.Equal(1, removed);
        Assert.False(await _repository.ExistsAsync(employee.Id));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenHandlerPassesDocumentsToAnotherIndex_RemovesThemFromBoth()
    {
        // Arrange
        using var dailyRepository = new FileAccessHistoryRepository(_configuration.DailyFileAccessHistory);
        using var monthlyRepository = new FileAccessHistoryRepository(_configuration.MonthlyFileAccessHistory);
        var history = new FileAccessHistory { AccessedDateUtc = DateTime.UtcNow, Path = "path" };
        await dailyRepository.AddAsync(history, o => o.ImmediateConsistency());
        await monthlyRepository.AddAsync(history, o => o.ImmediateConsistency());
        dailyRepository.DocumentsRemoving.AddHandler((_, args) => monthlyRepository.RemoveAsync(args.Documents, args.Options));

        // Act
        long removed = await dailyRepository.RemoveAllAsync(q => q);

        // Assert
        Assert.Equal(1, removed);
        Assert.False(await monthlyRepository.ExistsAsync(history.Id));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WhenHandlerRemovesOneDocumentAndThrows_Stops(bool isOnThePage)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var logs = Enumerable.Range(0, 5).Select(i => LogEventGenerator.Generate(companyId: i < 4 ? "removed" : "kept", date: DateTimeOffset.UtcNow)).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        bool isNested = false;
        repository.DocumentsRemoving.AddHandler(async (_, args) =>
        {
            if (isNested)
                return;

            isNested = true;
            await repository.RemoveAsync(isOnThePage ? args.Documents.First() : logs[4], args.Options);
            throw new InvalidOperationException();
        });

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => repository.RemoveAllAsync(q => q.Company("removed"), o => o.PageLimit(2)));

        // Assert
        Assert.Equal(4, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task RemoveAllAsync_WhenHandlerCancels_StopsAfterThePage(int cancelledPage)
    {
        // Arrange: a handler that fails on an earlier page doesn't hide the cancellation
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(Enumerable.Range(0, 3).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList(), o => o.ImmediateConsistency());
        int page = 0;
        repository.DocumentsRemoved.AddSyncHandler((_, _) => throw (++page == cancelledPage ? new OperationCanceledException() : new InvalidOperationException()));

        // Act & Assert
        await Assert.ThrowsAsync<OperationCanceledException>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(1)));
        Assert.Equal(3 - cancelledPage, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenHandlerCancelsAndADocumentFails_StopsAndReportsTheDocument()
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(Enumerable.Range(0, 4).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList(), o => o.ImmediateConsistency());
        int calls = 0;
        repository.DocumentsRemoved.AddSyncHandler((_, _) => throw new OperationCanceledException($"call {++calls}"));
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, """
            {"errors":true,"took":1,"items":[
              {"delete":{"_index":"i","_id":"1","status":400,"error":{"type":"illegal_argument_exception","reason":"failed"}}},
              {"delete":{"_index":"i","_id":"2","status":200,"result":"deleted"}}]}
            """);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(2)));

        // Assert
        Assert.StartsWith("Error removing 1 of 2 documents", exception.Message);
        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WhenHandlerFails_StopsOnlyBeforeTheRemove(bool failsBefore)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(Enumerable.Range(0, 3).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList(), o => o.ImmediateConsistency());
        int calls = 0;
        var handledEvent = failsBefore ? repository.DocumentsRemoving : repository.DocumentsRemoved;
        handledEvent.AddSyncHandler((_, _) => throw new InvalidOperationException($"call {++calls}"));

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => repository.RemoveAllAsync(q => q, o => o.PageLimit(1)));

        // Assert
        Assert.Equal("call 1", exception.Message);
        Assert.Equal(failsBefore ? 1 : 3, calls);
        Assert.Equal(failsBefore ? 3 : 0, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WhenSearchFailsInOneIndex_Throws(bool useSnapshotPaging)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        await repository.AddAsync(LogEventGenerator.Generate(date: DateTimeOffset.UtcNow.AddDays(-1)), o => o.ImmediateConsistency());
        await AddIndexThatCannotSortAsync();

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAllAsync(q => q.SortAscending(l => l.CompanyId), o => useSnapshotPaging ? o.SnapshotPaging() : o));
        Assert.Equal(2, await repository.CountAsync(o => o.ImmediateConsistency()));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAllAsync_WhenSearchFailsInOneIndex_Throws(bool useSnapshotPaging)
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(date: DateTimeOffset.UtcNow.AddDays(-1)), o => o.ImmediateConsistency());
        await AddIndexThatCannotSortAsync();

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _logRepository.PatchAllAsync(q => q.SortAscending(l => l.CompanyId), new ActionPatch<LogEvent>(l => l.Value = 1), o => useSnapshotPaging ? o.SnapshotPaging() : o));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAllAsync_WhenShardsFailOnALaterPageOfASnapshot_Throws(bool isPartial)
    {
        // Arrange: each document has its own page, and the snapshot loses one or all of its shards after the first one
        var logs = Enumerable.Range(0, 3).Select(i => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow.AddDays(i is 2 ? -1 : 0))).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        var patch = new ActionPatch<LogEvent>(_ =>
        {
            if (isPartial)
                Assert.True(_client.Indices.Delete(_configuration.DailyLogEvents.GetVersionedIndex(logs[2].Date.UtcDateTime)).IsValidResponse);
            else
                Assert.True(_client.ClearScroll(new ClearScrollRequest { ScrollId = "_all" }).IsValidResponse);
        });

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _logRepository.PatchAllAsync(q => q.SortDescending(l => l.Date), patch, o => o.SnapshotPaging().PageLimit(1)));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task RemoveAllAsync_WithDeleteByQueryWhenSearchFailsInOneIndex_Throws(bool isRetry, bool useRuntimeField)
    {
        // Arrange: delete by query needs no sort field, but the searches for the conflicts, for the IDs to announce and with a runtime field do
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(date: DateTimeOffset.UtcNow.AddDays(-1)), o => o.ImmediateConsistency());
        var otherLog = await AddIndexThatCannotSortAsync(hasIdField: false);
        if (isRetry)
        {
            await DisableRefreshAsync();
            Assert.True((await _client.IndexAsync(otherLog, i => i.Index(_configuration.DailyLogEvents.GetVersionedIndex(DateTime.UtcNow)), TestCancellationToken)).IsValidResponse);
        }

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(q => useRuntimeField ? q.RuntimeField("runtime", ElasticRuntimeFieldType.Keyword) : isRetry ? q : q.Id(log.Id, otherLog.Id)));
        Assert.Equal(isRetry ? 1 : 0, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
    }

    [Fact]
    public async Task RemoveAllAsync_WithOverriddenRemove_CallsItAndKeepsQuery()
    {
        // Arrange
        using var repository = new RemovingLogEventRepository(_faultConfiguration);
        var logs = Enumerable.Range(0, 4).Select(_ => LogEventGenerator.Generate(date: DateTimeOffset.UtcNow)).ToList();
        await repository.AddAsync(logs, o => o.ImmediateConsistency());
        repository.ProtectedId = logs[0].Id;
        var query = new RepositoryQuery<LogEvent>().Include(l => l.CompanyId);

        // Act
        long removed = await repository.RemoveAllAsync(query, new CommandOptions<LogEvent>().PageLimit(2));

        // Assert
        Assert.Equal(3, removed);
        Assert.Equal([1, 2], repository.RemovedCounts);
        Assert.Single(query.GetIncludes());
    }

    private sealed class RemovingLogEventRepository(MyAppElasticConfiguration configuration) : DailyLogEventRepository(configuration)
    {
        public List<int> RemovedCounts { get; } = [];
        public string? ProtectedId { get; set; }

        public override Task RemoveAsync(IEnumerable<LogEvent> documents, ICommandOptions? options = null)
        {
            documents = documents.Where(d => !String.Equals(d.Id, ProtectedId)).ToList();
            RemovedCounts.Add(documents.Count());
            return base.RemoveAsync(documents, options);
        }
    }

    /// <summary>Creates the index of today. Only version 1 gets the aliases, as before a reindex.</summary>
    private async Task<string> CreateLogIndexAsync(int shards = 1, int version = 1)
    {
        var logIndex = _configuration.DailyLogEvents;
        string name = logIndex.GetVersionedIndex(DateTime.UtcNow, version);
        var response = await _client.Indices.CreateAsync(name, c =>
        {
            logIndex.ConfigureIndex(c);
            c.Settings(s => s.NumberOfShards(shards).NumberOfReplicas(0));
            if (version is 1)
                c.AddAlias(logIndex.Name, new Alias()).AddAlias(logIndex.GetIndex(DateTime.UtcNow), new Alias());
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        return name;
    }

    /// <summary>Adds a document in an index whose mapping has at most the ID, so sorting by another field fails there.</summary>
    private async Task<LogEvent> AddIndexThatCannotSortAsync(bool hasIdField = true)
    {
        var log = LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), date: DateTimeOffset.UtcNow);
        string index = _configuration.DailyLogEvents.GetVersionedIndex(DateTime.UtcNow);
        var response = await _client.Indices.CreateAsync(index, c => c.Settings(s => s.NumberOfReplicas(0))
            .Mappings(m => m.Dynamic(DynamicMapping.False).Properties(hasIdField ? new Properties { ["id"] = new KeywordProperty() } : [])).AddAlias(_configuration.DailyLogEvents.Name, new Alias()), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        Assert.True((await _client.IndexAsync(log, i => i.Index(index).Refresh(Refresh.True), TestCancellationToken)).IsValidResponse);
        return log;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveAllAsync_WithDeleteByQuery_KeepsDocumentsHiddenByFilters(bool useConfigureQuery)
    {
        // Arrange
        using var repository = new FilteredLogEventRepository(_faultConfiguration, useConfigureQuery);
        var hidden = await repository.AddAsync(LogEventGenerator.Generate(companyId: "other tenant"), o => o.ImmediateConsistency());
        var found = await repository.AddAsync(LogEventGenerator.Generate(companyId: "tenant"), o => o.ImmediateConsistency());
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        var query = new RepositoryQuery<LogEvent>().Id(hidden.Id, found.Id);

        // Act
        long removed = await repository.RemoveAllAsync(query);

        // Assert
        Assert.Equal(1, removed);
        Assert.Equal([found.Id], _notified.OfType<string>());
        Assert.Single(query.Values);
        Assert.Equal(2, query.GetIds().Count);
        Assert.True(await repository.ExistsAsync(hidden.Id));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenRetryingSeveralPages_AppliesFiltersToEveryPageAndKeepsQuery()
    {
        // Arrange: every document conflicts with the first pass
        var logs = Enumerable.Range(1, 5).Select(_ => LogEventGenerator.Generate(companyId: "tenant", date: DateTimeOffset.UtcNow)).ToList();
        var hidden = LogEventGenerator.Generate(companyId: "other tenant", date: DateTimeOffset.UtcNow);
        await AddThenSaveUnsearchableAsync([.. logs, hidden]);
        _logRepository.BeforeQuery.AddSyncHandler((_, args) => ((IRepositoryQuery<LogEvent>)args.Query).Id(logs.Select(l => l.Id)));
        _logRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        var query = new RepositoryQuery<LogEvent>().ElasticFilter(new MatchAllQuery());

        // Act
        long removed = await _logRepository.RemoveAllAsync(query, new CommandOptions<LogEvent>().Retry(1).PageLimit(2));

        // Assert
        Assert.Equal(5, removed);
        Assert.Single(query.GetElasticFilters());
        Assert.NotEmpty(_notified);
        Assert.All(_notified, Assert.Null);
        Assert.Equal(hidden.Id, Assert.Single((await _logRepository.GetByIdsAsync(new Ids([.. logs.Select(l => l.Id), hidden.Id]))).Select(l => l.Id)));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenIndexesShareIds_RetriesOnlySelectedDocuments()
    {
        // Arrange: the last document isn't searchable until the retry
        var today = DateTimeOffset.UtcNow;
        var yesterday = today.AddDays(-1);
        string id = ObjectId.GenerateNewId().ToString(), otherId = ObjectId.GenerateNewId().ToString();
        await AddThenSaveUnsearchableAsync([LogEventGenerator.Generate(id, date: today), LogEventGenerator.Generate(id, date: yesterday), LogEventGenerator.Generate(otherId, date: today)]);
        await _logRepository.AddAsync(LogEventGenerator.Generate(otherId, date: yesterday));

        // Act: each page of the retry has one document, so documents with the same ID are on different pages
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(1).PageLimit(1));

        // Assert
        var remaining = Assert.Single((await _logRepository.GetAllAsync(o => o.ImmediateConsistency())).Documents);
        Assert.Equal(3, removed);
        Assert.Equal(otherId, remaining.Id);
        Assert.Equal(yesterday, remaining.Date);
    }

    [Fact]
    public async Task RemoveAllAsync_WhileDeleteByQueryRuns_KeepsWaiting()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.RespondWithTask(isCompleted: false, count: 3);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q);

        // Assert
        Assert.Equal(1, removed);
        Assert.True(_invoker.CountRequests(HttpMethod.GET, "/_tasks/") > 3);
    }

    [Theory]
    [InlineData(3, 1, 1, "2 of 3")]
    [InlineData(0, 0, 0, "0 of 0")]
    public async Task RemoveAllAsync_WhenDeleteByQueryTaskIsCanceled_Throws(int total, int deleted, int conflicts, string expected)
    {
        // Arrange: a canceled task succeeds, and doesn't know the total before its first search ends
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.RespondWithTask(isCompleted: true, total: total, deleted: deleted, conflicts: conflicts, isCanceled: true);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(q => q));

        // Assert
        Assert.Contains(expected, exception.Message);
        Assert.Contains("cancelled by user request", exception.Message);
    }

    [Fact]
    public async Task RemoveAllAsync_WhenDisposedDuringDeleteByQuery_CancelsTaskAndThrows()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.RespondWithTask(isCompleted: false, count: 100);

        // Act
        var remove = _logRepository.RemoveAllAsync(q => q);
        while (_invoker.CountRequests(HttpMethod.GET, "/_tasks/") is 0 && !remove.IsCompleted)
            await Task.Delay(1, TestCancellationToken);
        _logRepository.Dispose();

        // Assert
        await Assert.ThrowsAsync<OperationCanceledException>(() => remove);
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_cancel"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenTaskStatusIsForbidden_ThrowsAtOnce()
    {
        // Arrange: reading a task needs a cluster privilege
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 403, """{"error":{"type":"security_exception","reason":"unauthorized"},"status":403}""");

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.RemoveAllAsync(q => q));

        // Assert
        Assert.Contains("monitor", exception.Message);
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.GET, "/_tasks/"));
    }

    [Fact]
    public async Task RemoveAllAsync_WhenConflictsRemainAfterRetry_LogsThem()
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_delete_by_query", 200, """{"task":"n:1"}""");
        _invoker.RespondWithTask(isCompleted: true, total: 1, conflicts: 1);
        _invoker.Respond(HttpMethod.POST, "/_delete_by_query", 200, """{"task":"n:1"}""");
        _invoker.RespondWithTask(isCompleted: true, total: 1, conflicts: 1);

        // Act
        long removed = await _logRepository.RemoveAllAsync(q => q, o => o.Retry(1));

        // Assert
        Assert.Equal(0, removed);
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Warning && l.Message.Contains("1 unresolved version conflicts"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoveAllAsync_WithDeleteByQuery_RemovesDocumentsFromCacheAndNotifies(bool canClosePointInTime)
    {
        // Arrange
        using var repository = new DailyLogEventRepository(_faultConfiguration);
        var log = await repository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency().Cache());
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        if (!canClosePointInTime)
            _invoker.DropResponse(HttpMethod.DELETE, "/_pit");

        // Act
        long removed = await repository.RemoveAllAsync(q => q.Id(log.Id), o => o.Cache(false));

        // Assert
        Assert.Equal(1, removed);
        Assert.Contains(log.Id, _notified);
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_delete_by_query"));
        Assert.Null(await repository.GetByIdAsync(log.Id, o => o.Cache()));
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
    public async Task WriteAsync_WithEmptyId_ThrowsArgumentException()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => _repository.PatchAsync("", new ActionPatch<Employee>(e => e.Name = "patched")));
        await Assert.ThrowsAsync<ArgumentException>(() => _repository.RemoveAsync(""));
    }

    [Fact]
    public async Task SaveAsync_WithSkipVersionCheck_OverwritesNewerDocument()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        employee.Version = "1:9999";

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _repository.SaveAsync(employee));
        await _repository.SaveAsync(employee, o => o.SkipVersionCheck());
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
    public async Task PatchAsync_WithMaxRetryCount_RetriesConflict()
    {
        // Arrange
        var employee = await _repository.AddAsync(NewEmployee("one"));
        int attempts = 0;
        var patch = new ActionPatch<Employee>(e =>
        {
            if (++attempts is 1)
                ChangeInElasticsearchAsync(employee, "newer").GetAwaiter().GetResult();

            e.CompanyName = "patched";
        });

        // Act
        await _repository.PatchAsync(employee.Id, patch, o => o.Retry(Int32.MaxValue));

        // Assert
        var stored = await _repository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.Equal("newer", stored?.Name);
        Assert.Equal("patched", stored?.CompanyName);
    }

    [Fact]
    public async Task RemoveAllAsync_WithMaxRetryCount_RetriesConflict()
    {
        // Arrange
        using var repository = new IdentityWithNoCachingRepository(_faultConfiguration);
        await repository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_delete_by_query", 200, """{"task":"n:1"}""");
        _invoker.RespondWithTask(isCompleted: true, total: 1, conflicts: 1);

        // Act & Assert
        Assert.Equal(1, await repository.RemoveAllAsync(o => o.Retry(Int32.MaxValue)));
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

    /// <summary>Saves the documents so that search still finds their previous version, and a delete by query skips them.</summary>
    private async Task AddThenSaveUnsearchableAsync(IReadOnlyCollection<LogEvent> logs)
    {
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        await _logRepository.SaveAsync(logs);
    }

    private async Task DisableRefreshAsync()
    {
        var response = await _client.Indices.PutSettingsAsync("daily-logevents-*", r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Waits for a scheduled refresh that is still running, which could otherwise make the next write searchable.
        await _client.Indices.RefreshAsync("daily-logevents-*", TestCancellationToken);
    }

    private static Employee NewEmployee(string name) => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), name);

    /// <summary>Changes the stored document without the repository, like another process or a write whose response got lost.</summary>
    private async Task ChangeInElasticsearchAsync(Employee employee, string name)
    {
        var changed = EmployeeGenerator.Generate(employee.Id, name);
        var response = await _client.IndexAsync(changed, i => i.Index(_configuration.Employees.Name).Id(changed.Id), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }

    private async Task BlockWritesAsync(bool isBlocked, string? index = null)
    {
        var response = await _client.Indices.PutSettingsAsync(index ?? _configuration.Employees.Name, r => r.Settings(s => s.Blocks(b => b.Write(isBlocked))), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }

    /// <summary>Tells the test which documents are removed from the cache because their write failed.</summary>
    private sealed class FailedWriteRepository(MyAppElasticConfiguration configuration, Action<IReadOnlyCollection<ModifiedDocument<Employee>>> onInvalidating) : EmployeeRepository(configuration)
    {
        protected override Task InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<Employee>> documents, ChangeType? changeType = null)
        {
            if (changeType is null)
                onInvalidating(documents);

            return base.InvalidateCacheAsync(documents, changeType);
        }
    }

    /// <summary>Can't remove a written document from the cache.</summary>
    private sealed class FailingCacheRepository(MyAppElasticConfiguration configuration) : EmployeeRepository(configuration)
    {
        protected override Task InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<Employee>> documents, ChangeType? changeType = null)
            => throw new InvalidOperationException("Cache is down");
    }

    /// <summary>A clock on which every request takes <paramref name="requestDuration"/>.</summary>
    private sealed class SlowRequestTimeProvider(Func<int> countRequests, TimeSpan requestDuration) : TimeProvider
    {
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => countRequests() * requestDuration.Ticks;
    }
}
