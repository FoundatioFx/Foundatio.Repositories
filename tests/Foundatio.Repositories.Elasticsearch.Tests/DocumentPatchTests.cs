using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>Which document a patch reads and writes, and what it reports when some of the documents fail.</summary>
public sealed class DocumentPatchTests : ElasticRepositoryTestBase
{
    private const string PipelineId = "document-patch-tests";

    private readonly FaultInjectingElasticConfiguration _faultConfiguration;
    private readonly FaultInjectingRequestInvoker _invoker;
    private readonly EmployeeRepository _employeeRepository;
    private readonly EmployeeWithPipelineRepository _pipelineRepository;
    private readonly DailyLogEventRepository _logRepository;
    private readonly ChildRepository _childRepository;
    private readonly List<string?> _notified = [];

    public DocumentPatchTests(ITestOutputHelper output) : base(output)
    {
        _faultConfiguration = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        _invoker = _faultConfiguration.Invoker;
        _employeeRepository = new EmployeeRepository(_faultConfiguration);
        _pipelineRepository = new EmployeeWithPipelineRepository(_faultConfiguration.Employees, PipelineId);
        _logRepository = new DailyLogEventRepository(_faultConfiguration);
        _childRepository = new RoutedChildRepository(_faultConfiguration);

        _employeeRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        _pipelineRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        _childRepository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        var response = await _client.Ingest.PutPipelineAsync(PipelineId, p => p.Processors(pr => pr.Lowercase(l => l.Field("name"))));
        Assert.True(response.IsValidResponse, response.DebugInformation);
        await RemoveDataAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        await _client.Ingest.DeletePipelineAsync(PipelineId);
        await base.DisposeAsync();
    }

    public enum PatchType { Action, Json, Partial, Script }

    private sealed class RoutedChildRepository : ChildRepository
    {
        public RoutedChildRepository(MyAppElasticConfiguration configuration) : base(configuration)
        {
            HasParent = true;
        }
    }

    private sealed class OverridingEmployeeRepository : EmployeeRepository
    {
        public OverridingEmployeeRepository(MyAppElasticConfiguration configuration, bool useCache = true) : base(configuration)
        {
            if (!useCache)
                DisableCache();
        }

        public List<IRepositoryQuery> InvalidatedQueries { get; } = [];
        public List<string?> PublishedIds { get; } = [];

        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<Employee> query)
        {
            InvalidatedQueries.Add(query);
            return base.InvalidateCacheByQueryAsync(query);
        }

        protected override Task PublishChangeTypeMessageAsync(ChangeType changeType, string? id, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
        {
            PublishedIds.Add(id);
            return base.PublishChangeTypeMessageAsync(changeType, id, data, delay);
        }
    }

    private sealed class CompanyLogEventRepository(MyAppElasticConfiguration configuration, string companyId) : DailyLogEventRepository(configuration)
    {
        protected override IRepositoryQuery<LogEvent> NewQuery() => base.NewQuery().Company(companyId);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Partial, false)]
    [InlineData(PatchType.Script, false)]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    [InlineData(PatchType.Partial, true)]
    [InlineData(PatchType.Script, true)]
    public async Task PatchAsync_WithDocumentsNotYetSearchable_PatchesAll(PatchType patchType, bool usePipeline)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        var employees = NewEmployees(2);
        await repository.AddAsync(employees);

        // Act
        long modified = await repository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal(2, modified);
        Assert.All(await repository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => Assert.Equal("patched", e.Name));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WhenSearchIsBehindLastSave_KeepsSavedChanges(PatchType patchType)
    {
        // Arrange
        var logs = new List<LogEvent> { LogEventGenerator.Generate(stuff: "old"), LogEventGenerator.Generate(stuff: "old") };
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        logs[0].Meta.Stuff = "new";
        await _logRepository.SaveAsync(logs[0]);

        // Act
        await _logRepository.PatchAsync(GetIds(logs), Set(patchType, "message", "patched"));

        // Assert
        var stored = await _logRepository.GetByIdAsync(logs[0].Id, o => o.Cache(false));
        Assert.Equal("patched", stored?.Message);
        Assert.Equal("new", stored?.Meta.Stuff);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WithDefaultExcludes_KeepsExcludedFields(PatchType patchType)
    {
        // Arrange
        using var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_faultConfiguration);
        var logs = new List<LogEvent> { LogEventGenerator.Generate(companyId: "company"), LogEventGenerator.Generate(companyId: "company") };
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());

        // Act
        await repository.PatchAsync(GetIds(logs), Set(patchType, "message", "patched"));

        // Assert
        Assert.All(await _logRepository.GetByIdsAsync(GetIds(logs), o => o.Cache(false)), l => Assert.Equal("company", l.CompanyId));
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    public async Task PatchAsync_WhenDocumentIsSavedMeanwhile_RetriesUnlessVersionCheckIsSkipped(int count, bool skipVersionCheck)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        var patch = new ActionPatch<Employee>(e =>
        {
            if (e.Id == employees[0].Id && calls++ is 0)
                SaveConcurrently(e.Id, "concurrent");

            e.Name = "patched";
        });

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), patch, o => o.VersionCheck(!skipVersionCheck));

        // Assert
        var stored = await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache(false));
        Assert.Equal(count, modified);
        Assert.Equal("patched", stored?.Name);
        Assert.Equal(skipVersionCheck ? 1 : 2, calls);
        Assert.Equal(skipVersionCheck ? employees[0].CompanyName : "concurrent", stored?.CompanyName);
    }

    [Fact]
    public async Task PatchAsync_WhenSeveralDocumentsConflict_RetriesThemInOneRequest()
    {
        // Arrange
        var employees = NewEmployees(5);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _notified.Clear();
        var seen = new HashSet<string>();
        var patch = new ActionPatch<Employee>(e =>
        {
            if (seen.Add(e.Id))
                SaveConcurrently(e.Id, "concurrent");

            e.Name = "patched";
        });
        int bulksBefore = _invoker.CountRequests(HttpMethod.POST, "/_bulk");
        int getsBefore = _invoker.CountRequests(HttpMethod.GET, "/_doc/");

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), patch);

        // Assert
        Assert.Equal(5, modified);
        Assert.Equal(employees.Select(e => e.Id), _notified);
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_bulk") - bulksBefore);
        Assert.Equal(0, _invoker.CountRequests(HttpMethod.GET, "/_doc/") - getsBefore);
    }

    [Fact]
    public async Task PatchAsync_WhenOneDocumentAlwaysConflicts_ReportsTheOthersAndThrows()
    {
        // Arrange
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        _notified.Clear();
        var updatedIds = new List<string>();
        int saves = 0;
        var patch = new ActionPatch<Employee>(e =>
        {
            if (e.Id == employees[1].Id)
                SaveConcurrently(e.Id, $"concurrent {++saves}");

            e.Name = "patched";
        });

        // Act
        var exception = await Assert.ThrowsAsync<VersionConflictDocumentException>(() =>
            _employeeRepository.PatchAsync(GetIds(employees), patch, o => o.Retry(1).UpdateCallback(updatedIds.AddRange)));

        // Assert
        Assert.Contains($"1 of 3 documents (ids: {employees[1].Id})", exception.Message);
        Assert.Equal([employees[0].Id, employees[2].Id], _notified);
        Assert.Equal([employees[0].Id, employees[2].Id], updatedIds);
        Assert.Equal("patched", (await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache()))?.Name);
    }

    [Fact]
    public async Task PatchAsync_WhenActionThrowsInLaterBatch_ReportsEarlierBatches()
    {
        // Arrange
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _notified.Clear();
        var patch = new ActionPatch<Employee>(e => e.Name = e.Id == employees[2].Id ? throw new InvalidOperationException("Bad document") : "patched");

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => _employeeRepository.PatchAsync(GetIds(employees), patch, o => o.PageLimit(2)));

        // Assert
        Assert.Equal([employees[0].Id, employees[1].Id], _notified);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Partial, false)]
    [InlineData(PatchType.Script, false)]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    [InlineData(PatchType.Partial, true)]
    [InlineData(PatchType.Script, true)]
    public async Task PatchAsync_WithMissingId_PatchesTheOthersAndThrowsNotFound(PatchType patchType, bool usePipeline)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        var employees = NewEmployees(2);
        await repository.AddAsync(employees[1], o => o.ImmediateConsistency());
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<DocumentNotFoundException>(() => repository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched")));

        // Assert
        Assert.Equal(employees[0].Id, exception.Id);
        Assert.Equal([employees[1].Id], _notified);
        Assert.Equal("patched", (await repository.GetByIdAsync(employees[1].Id, o => o.Cache(false)))?.Name);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WhenScriptFails_ReportsTheCause(int count)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.PatchAsync(GetIds(employees), new ScriptPatch("if (ctx._source.age > 0) { throw new IllegalArgumentException('Bad amount'); }")));

        // Assert
        Assert.Contains(employees[0].Id, exception.Message);
        Assert.Contains("Bad amount", exception.Message);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WithEmptyIdAmongOthers_ThrowsWithoutPatching(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _notified.Clear();

        // Act
        await Assert.ThrowsAsync<ArgumentException>(() => _employeeRepository.PatchAsync(new Ids(employees[0].Id, "", employees[1].Id), Set(patchType, "name", "patched")));

        // Assert
        Assert.Empty(_notified);
    }

    [Fact]
    public async Task PatchAsync_WithDuplicateId_PatchesItOnce()
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _notified.Clear();

        // Act
        long modified = await _employeeRepository.PatchAsync(new Ids(employees[0].Id, employees[0].Id, employees[1].Id), new ScriptPatch("ctx._source.age += 1000;"));

        // Assert
        Assert.Equal(2, modified);
        Assert.Equal(employees.Select(e => e.Id), _notified);
        Assert.Equal(employees[0].Age + 1000, (await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache(false)))?.Age);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WithIdHiddenByBeforeQuery_PatchesOnlyTheOthers(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(3);
        employees.ForEach(e => e.CompanyId = "tenant");
        var hidden = employees[1];
        hidden.CompanyId = "other tenant";
        await _employeeRepository.AddAsync(employees);
        _notified.Clear();
        _employeeRepository.BeforeQuery.AddSyncHandler((_, args) => args.Query.Company("tenant"));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched")));
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(new Ids(hidden.Id, hidden.Id), Set(patchType, "name", "patched")));

        // Assert
        Assert.Equal(hidden.Id, exception.Id);
        Assert.Equal([employees[0].Id, employees[2].Id], _notified);
        Assert.Equal(hidden.Name, (await _employeeRepository.GetByIdAsync(hidden.Id, o => o.Cache(false)))?.Name);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WithIdHiddenByNewQuery_PatchesOnlyTheOthers(PatchType patchType)
    {
        // Arrange
        var visible = LogEventGenerator.Generate(message: "original", companyId: "tenant", createdUtc: DateTime.UtcNow);
        var hidden = LogEventGenerator.Generate(message: "original", companyId: "other tenant", createdUtc: DateTime.UtcNow);
        await _logRepository.AddAsync([visible, hidden]);
        using var repository = new CompanyLogEventRepository(_faultConfiguration, "tenant");

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => repository.PatchAsync(GetIds([visible, hidden]), Set(patchType, "message", "patched")));

        // Assert
        Assert.Equal("patched", (await _logRepository.GetByIdAsync(visible.Id, o => o.Cache(false)))?.Message);
        Assert.Equal("original", (await _logRepository.GetByIdAsync(hidden.Id, o => o.Cache(false)))?.Message);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    public async Task PatchAsync_WithIdsAndSoftDeletedParent_PatchesChildrenOnlyWhenIncluded(PatchType patchType, bool includeSoftDeletes)
    {
        // Arrange
        var children = await AddChildrenAsync(2, isParentDeleted: true);

        // Act
        long modified = await _childRepository.PatchAsync(GetIds(children), Set(patchType, "childProperty", "patched"), o => o.IncludeSoftDeletes(includeSoftDeletes));

        // Assert
        Assert.Equal(includeSoftDeletes ? 2 : 0, modified);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Script, true)]
    public async Task PatchAsync_WhenStillRejectedAfterRetries_DoesNotSendTheRest(PatchType patchType, bool usePipeline)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        string path = usePipeline ? "/_update_by_query" : "/_bulk";
        var employees = NewEmployees(3);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        int requestsBefore = _invoker.CountRequests(HttpMethod.POST, path);
        _invoker.Respond(HttpMethod.POST, path, 429, """{"error":{"type":"es_rejected_execution_exception","reason":"queue full"},"status":429}""", count: 2);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"), o => o.Retry(1).PageLimit(1)));

        // Assert
        Assert.Contains("3 of 3 documents", exception.Message);
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, path) - requestsBefore);
    }

    [Theory]
    [InlineData(PatchType.Action, false, 1)]
    [InlineData(PatchType.Json, false, 1)]
    [InlineData(PatchType.Partial, false, 1)]
    [InlineData(PatchType.Script, false, 1)]
    [InlineData(PatchType.Script, true, 1)]
    [InlineData(PatchType.Action, false, 2)]
    [InlineData(PatchType.Json, false, 2)]
    [InlineData(PatchType.Partial, false, 2)]
    [InlineData(PatchType.Script, false, 2)]
    [InlineData(PatchType.Script, true, 2)]
    public async Task PatchAsync_WhenAppliedButResponseIsLost_InvalidatesCache(PatchType patchType, bool usePipeline, int count)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        var employees = NewEmployees(count);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        SaveConcurrently(employees[0].Id, "applied");
        _invoker.Respond(HttpMethod.POST, usePipeline ? "/_update_by_query" : "/_bulk", 504, "{}");

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"), o => o.Retry(0)));

        // Assert
        Assert.Equal("applied", (await repository.GetByIdAsync(employees[0].Id, o => o.Cache()))?.CompanyName);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    public async Task PatchAsync_WithIdsAndSoftDeletedDocument_PatchesItOnlyWhenIncluded(PatchType patchType, bool includeSoftDeletes)
    {
        // Arrange
        var employees = NewEmployees(2);
        employees[0].IsDeleted = true;
        await _employeeRepository.AddAsync(employees);

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"), o => o.IncludeSoftDeletes(includeSoftDeletes));

        // Assert
        Assert.Equal(includeSoftDeletes ? 2 : 1, modified);
    }

    [Fact]
    public async Task PatchAsync_WithScriptAndPipelineAfterSave_RetriesAndKeepsSavedChanges()
    {
        // Arrange
        var employee = await AddThenSaveUnsearchableAsync();

        // Act
        bool modified = await _pipelineRepository.PatchAsync(employee.Id, Set(PatchType.Script, "name", "PATCHED"), o => o.Retry(1));

        // Assert
        var stored = await _pipelineRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.True(modified);
        Assert.Equal("patched", stored?.Name);
        Assert.Equal("saved", stored?.CompanyName);
    }

    [Fact]
    public async Task PatchAsync_WithScriptAndPipelineAfterSaveAndNoRetries_ThrowsVersionConflict()
    {
        // Arrange
        var employee = await AddThenSaveUnsearchableAsync();

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _pipelineRepository.PatchAsync(employee.Id, Set(PatchType.Script, "name", "PATCHED"), o => o.Retry(0)));
    }

    [Fact]
    public async Task PatchAsync_WithScriptAndPipelineWhenShardFails_ThrowsDocumentException()
    {
        // Arrange
        var employee = await _pipelineRepository.AddAsync(NewEmployees(1)[0]);
        _invoker.Respond(HttpMethod.POST, "/_update_by_query", 500, """{"took":1,"timed_out":false,"total":0,"updated":0,"deleted":0,"batches":0,"version_conflicts":0,"noops":0,"failures":[{"shard":0,"index":"employees","status":500,"reason":{"type":"shard_failure","reason":"disk error"} }]}""");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _pipelineRepository.PatchAsync(employee.Id, Set(PatchType.Script, "name", "patched")));
    }

    [Theory]
    [InlineData(PatchType.Action, 1)]
    [InlineData(PatchType.Json, 1)]
    [InlineData(PatchType.Partial, 1)]
    [InlineData(PatchType.Script, 1)]
    [InlineData(PatchType.Action, 2)]
    [InlineData(PatchType.Json, 2)]
    [InlineData(PatchType.Partial, 2)]
    [InlineData(PatchType.Script, 2)]
    public async Task PatchAsync_WhenRejected_Retries(PatchType patchType, int count)
    {
        // Arrange
        const string rejected = """{"error":{"type":"es_rejected_execution_exception","reason":"queue full"},"status":429}""";
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        if (patchType is PatchType.Action or PatchType.Json)
            _invoker.Respond(HttpMethod.POST, "/_mget", 429, rejected);
        _invoker.Respond(HttpMethod.POST, "/_bulk", 429, rejected);

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal(count, modified);
        Assert.All(await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => Assert.Equal("patched", e.Name));
    }

    [Fact]
    public async Task PatchAsync_WhenReadsAreRejectedPerDocument_Retries()
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees);
        var errors = employees.Select(e => $$"""{"_index":"employees","_id":"{{e.Id}}","error":{"type":"es_rejected_execution_exception","reason":"queue full"} }""");
        _invoker.Respond(HttpMethod.POST, "/_mget", 200, $$"""{"docs":[{{String.Join(",", errors)}}]}""");

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), Set(PatchType.Action, "name", "patched"));

        // Assert
        Assert.Equal(2, modified);
    }

    [Theory]
    [InlineData(PatchType.Action, false, 1)]
    [InlineData(PatchType.Json, false, 1)]
    [InlineData(PatchType.Partial, true, 1)]
    [InlineData(PatchType.Action, false, 2)]
    [InlineData(PatchType.Json, false, 2)]
    [InlineData(PatchType.Partial, true, 2)]
    public async Task PatchAsync_WhenIndexHasNoSequenceNumbers_ThrowsInsteadOfOverwriting(PatchType patchType, bool usePipeline, int count)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        await _client.Indices.DeleteAsync("employees", TestCancellationToken);
        var response = await _client.Indices.CreateAsync<Employee>("employees", c => c
            .Mappings(m => m.Properties(p => p.Keyword(e => e.Id)))
            .Settings(s => s.AddOtherSetting("index.disable_sequence_numbers", true)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        var employees = NewEmployees(count);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        var patch = patchType is PatchType.Action
            ? new ActionPatch<Employee>(e =>
            {
                calls++;
                e.Name = "patched";
            })
            : Set(patchType, "name", "patched");

        // Act
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => repository.PatchAsync(GetIds(employees), patch));

        // Assert
        Assert.Equal(0, calls);
        Assert.DoesNotContain(await repository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => e.Name is "patched");
        Assert.Equal(count, await repository.PatchAsync(GetIds(employees), patch, o => o.SkipVersionCheck()));
    }

    [Fact]
    public async Task PatchAsync_WhenReindexMovesAliasMeanwhile_WritesToTheNewIndex()
    {
        // Arrange
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        string alias = _faultConfiguration.DailyLogEvents.GetIndex(new Id(log.Id));
        string oldIndex = (await _client.GetIndicesPointingToAliasAsync(alias)).Single();
        bool isMoved = false;
        var patch = new ActionPatch<LogEvent>(l =>
        {
            if (!isMoved)
                MoveAlias(alias, oldIndex, oldIndex.Replace("-v1-", "-v2-"));

            isMoved = true;
            l.Message = "patched";
        });

        // Act
        await _logRepository.PatchAsync(log.Id, patch);

        // Assert
        Assert.Equal("patched", (await _logRepository.GetByIdAsync(log.Id, o => o.Cache(false)))?.Message);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WithIdsWhenDailyIndexIsMissing_DoesNotCreateIt(PatchType patchType)
    {
        // Arrange
        var ids = new Ids(ObjectId.GenerateNewId().ToString(), ObjectId.GenerateNewId().ToString());

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => _logRepository.PatchAsync(ids, Set(patchType, "message", "patched")));

        // Assert
        Assert.Empty(await _client.GetIndicesPointingToAliasAsync(_faultConfiguration.DailyLogEvents.GetIndex(ids[0])));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WhenActionChangesIndexDate_UpdatesDocumentInPlace(int count)
    {
        // Arrange
        var logs = Enumerable.Range(0, count).Select(_ => LogEventGenerator.Generate()).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());

        // Act
        await _logRepository.PatchAsync(GetIds(logs), new ActionPatch<LogEvent>(l => l.Date = l.Date.AddDays(-3)), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(count, await _logRepository.CountAsync());
    }

    [Theory]
    [InlineData(PatchType.Action, 1)]
    [InlineData(PatchType.Json, 1)]
    [InlineData(PatchType.Partial, 1)]
    [InlineData(PatchType.Script, 1)]
    [InlineData(PatchType.Action, 2)]
    [InlineData(PatchType.Json, 2)]
    [InlineData(PatchType.Partial, 2)]
    [InlineData(PatchType.Script, 2)]
    public async Task PatchAsync_WhenIdHasDateOfOtherIndex_PatchesStoredDocument(PatchType patchType, int count)
    {
        // Arrange
        var logs = Enumerable.Range(0, count).Select(_ => LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), date: DateTimeOffset.UtcNow.AddDays(-3))).ToList();
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());

        // Act
        long modified = await _logRepository.PatchAsync(GetIds(logs), Set(patchType, "message", "patched"), o => o.ImmediateConsistency());

        // Assert
        var stored = (await _logRepository.GetAllAsync()).Documents;
        Assert.Equal(count, modified);
        Assert.Equal(count, stored.Count);
        Assert.All(stored, l => Assert.Equal("patched", l.Message));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WhenIdHasNoDate_PatchesStoredDocument(PatchType patchType)
    {
        // Arrange
        await _logRepository.AddAsync(LogEventGenerator.Generate("custom", date: DateTimeOffset.UtcNow), o => o.ImmediateConsistency());

        // Act
        bool modified = await _logRepository.PatchAsync("custom", Set(patchType, "message", "patched"), o => o.ImmediateConsistency());

        // Assert
        Assert.True(modified);
        Assert.Equal("patched", (await _logRepository.GetAllAsync()).Documents.Single().Message);
    }

    [Theory]
    [InlineData(PatchType.Action, 1)]
    [InlineData(PatchType.Json, 1)]
    [InlineData(PatchType.Partial, 1)]
    [InlineData(PatchType.Script, 1)]
    [InlineData(PatchType.Action, 2)]
    [InlineData(PatchType.Json, 2)]
    [InlineData(PatchType.Partial, 2)]
    [InlineData(PatchType.Script, 2)]
    public async Task PatchAsync_WithChildIdsWithoutRouting_PatchesStoredDocuments(PatchType patchType, int count)
    {
        // Arrange
        var children = await AddChildrenAsync(count);

        // Act
        long modified = await _childRepository.PatchAsync(GetIds(children), Set(patchType, "childProperty", "patched"), o => o.ImmediateConsistency());

        // Assert
        var stored = (await _childRepository.GetAllAsync()).Documents;
        Assert.Equal(count, modified);
        Assert.Equal(count, stored.Count);
        Assert.All(stored, c => Assert.Equal("patched", c.ChildProperty));
    }

    [Fact]
    public async Task PatchAsync_WithSameChildWithAndWithoutRouting_PatchesItOnce()
    {
        // Arrange
        var child = (await AddChildrenAsync(1))[0];
        int calls = 0;
        var patch = new ActionPatch<Child>(c => c.ChildProperty = $"patched {++calls}");

        // Act
        await _childRepository.PatchAsync(new Ids(new Id(child.Id), new Id(child.Id, child.ParentId)), patch);

        // Assert
        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WithRoutedId_InvalidatesCacheAndNotifiesByDocumentId(PatchType patchType)
    {
        // Arrange
        var child = (await AddChildrenAsync(1))[0];
        var id = new Id(child.Id, child.ParentId);

        // Act
        await _childRepository.PatchAsync(id, Set(patchType, "childProperty", "patched"));

        // Assert
        Assert.Equal([child.Id], _notified);
        Assert.Equal("patched", (await _childRepository.GetByIdsAsync([id], o => o.Cache())).Single().ChildProperty);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WhenHandlerReadsCache_ReturnsPatchedDocument(PatchType patchType)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(NewEmployees(1)[0], o => o.Cache());
        string? nameInHandler = null;
        _employeeRepository.DocumentsChanged.AddHandler(async (_, _) => nameInHandler = (await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache()))?.Name);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal("patched", nameInHandler);
    }

    [Theory]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WithIdsWhenIndexIsMissing_CreatesItWithMappings(PatchType patchType)
    {
        // Arrange
        await _client.Indices.DeleteAsync("employees", TestCancellationToken);

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(GetIds(NewEmployees(2)), Set(patchType, "name", "patched")));

        // Assert
        var response = await _client.Indices.GetMappingAsync("employees", TestCancellationToken);
        Assert.NotEmpty(response.Mappings.Values.Single().Mappings.Properties!);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAllAsync_WhenSearchIsIncompleteOrBehind_KeepsStoredFields(PatchType patchType)
    {
        // Arrange
        using var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_faultConfiguration);
        var log = await _logRepository.AddAsync(LogEventGenerator.Generate(companyId: "company", stuff: "old"), o => o.ImmediateConsistency());
        log.Meta.Stuff = "new";
        await _logRepository.SaveAsync(log);

        // Act
        long modified = await repository.PatchAllAsync(q => q.Company("company"), Set(patchType, "message", "patched"));

        // Assert
        var stored = await _logRepository.GetByIdAsync(log.Id, o => o.Cache(false));
        Assert.Equal(1, modified);
        Assert.Equal("patched", stored?.Message);
        Assert.Equal("company", stored?.CompanyId);
        Assert.Equal("new", stored?.Meta.Stuff);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAllAsync_WhenDocumentsAreSavedMeanwhile_RetriesThemTogetherUnlessVersionCheckIsSkipped(bool skipVersionCheck)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        var patch = new ActionPatch<Employee>(e =>
        {
            if (calls++ < 2)
                SaveConcurrently(e.Id, "concurrent");

            e.Name = "patched";
        });
        int bulksBefore = _invoker.CountRequests(HttpMethod.POST, "/_bulk");

        // Act
        long modified = await _employeeRepository.PatchAllAsync(q => q, patch, o => o.VersionCheck(!skipVersionCheck));

        // Assert
        var stored = await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache(false));
        Assert.Equal(2, modified);
        Assert.Equal("patched", stored?.Name);
        Assert.Equal(skipVersionCheck ? 2 : 4, calls);
        Assert.Equal(skipVersionCheck ? 1 : 2, _invoker.CountRequests(HttpMethod.POST, "/_bulk") - bulksBefore);
        Assert.Equal(skipVersionCheck ? employees[0].CompanyName : "concurrent", stored?.CompanyName);
    }

    [Theory]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Partial, false)]
    [InlineData(PatchType.Script, false)]
    [InlineData(PatchType.Partial, true)]
    public async Task PatchAllAsync_WhenItemFails_PatchesEveryPageAndThrows(PatchType patchType, bool usePipeline)
    {
        // Arrange
        ISearchableRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        var employees = NewEmployees(5);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        _notified.Clear();
        var updatedIds = new List<string>();
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":200,"result":"updated","_version":2,"_seq_no":7,"_primary_term":1 } },
              {"index":{"_index":"employees","_id":"{{employees[1].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } }
            ]}
            """, count: 2);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() =>
            repository.PatchAllAsync(q => q, Set(patchType, "name", "patched"), o => o.PageLimit(2).UpdateCallback(updatedIds.AddRange)));

        // Assert: both responses report the second document of their page as failed
        string[] successfulIds = [employees[0].Id, employees[2].Id, employees[4].Id];
        Assert.Contains($"2 of 5 documents (ids: {employees[1].Id}, {employees[3].Id})", exception.Message);
        Assert.Contains("Bad name", exception.Message);
        Assert.Equal(successfulIds, _notified);
        Assert.Equal(successfulIds, updatedIds);
        Assert.Equal("patched", (await repository.GetByIdAsync(employees[4].Id, o => o.Cache()))?.Name);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WhenDocumentIsRemovedMeanwhile_PatchesTheOthers(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        await _employeeRepository.RemoveAsync(employees[1].Id);
        _notified.Clear();

        // Act: the search still finds the removed document
        long modified = await _employeeRepository.PatchAllAsync(q => q, Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal(2, modified);
        Assert.Equal([employees[0].Id, employees[2].Id], _notified);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WithOverrides_InvalidatesByQueryAndPublishesChangeType(PatchType patchType)
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration);
        var employees = NewEmployees(2);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Notifications(false));
        var query = new RepositoryQuery<Employee>().FieldCondition(e => e.Name, ComparisonOperator.Contains, "employee");

        // Act
        await repository.PatchAllAsync(query, Set(patchType, "name", "patched"));

        // Assert
        Assert.Contains(query, repository.InvalidatedQueries);
        Assert.Equal(employees.Select(e => e.Id), repository.PublishedIds);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WhenPatchChangesSortedField_PatchesEveryDocumentOnce(PatchType patchType)
    {
        // Arrange: each patched document moves behind the ones that aren't patched yet
        await _employeeRepository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());

        var updatedIds = new List<string>();

        // Act
        long modified = await _employeeRepository.PatchAllAsync(q => q.SortAscending(e => e.Name), Set(patchType, "name", "z patched"),
            o => o.PageLimit(1).ImmediateConsistency().UpdateCallback(updatedIds.AddRange));

        // Assert
        Assert.Equal(3, modified);
        Assert.Equal(3, updatedIds.Distinct().Count());
        Assert.Equal(3, updatedIds.Count);
    }

    [Fact]
    public async Task PatchAllAsync_WhenLaterPageThrows_InvalidatesByQueryAndLogsEarlierFailures()
    {
        // Arrange: the first document fails, the second is patched and the third throws
        using var repository = new OverridingEmployeeRepository(_faultConfiguration);
        var employees = NewEmployees(3);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[{"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } }]}
            """);
        var query = new RepositoryQuery<Employee>();
        var patch = new ActionPatch<Employee>(e =>
        {
            if (e.Id == employees[2].Id)
                throw new InvalidOperationException();

            e.Name = "patched";
        });

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => repository.PatchAllAsync(query, patch, new CommandOptions<Employee>().PageLimit(1)));

        // Assert
        Assert.Contains(query, repository.InvalidatedQueries);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[0].Id) && l.Message.Contains("Bad name"));
    }

    [Fact]
    public async Task PatchAllAsync_WithCacheKey_DoesNotCacheTheSearchForIds()
    {
        // Arrange
        await _employeeRepository.AddAsync(NewEmployees(2), o => o.ImmediateConsistency());

        // Act
        await _employeeRepository.PatchAllAsync(q => q, Set(PatchType.Partial, "name", "patched"), o => o.Cache("employees").PageLimit(10).ImmediateConsistency());

        // Assert
        var found = await _employeeRepository.FindAsync(q => q, o => o.Cache("employees").PageLimit(10));
        Assert.Equal(["patched", "patched"], found.Documents.Select(e => e.Name));
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryTaskFails_NotifiesAndThrows()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, """
            {"completed":true,"task":{"node":"n","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{},
              "status":{"total":3,"updated":2,"created":0,"deleted":0,"batches":1,"version_conflicts":0,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0} },
              "error":{"type":"script_exception","reason":"runtime error"} }
            """);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));

        // Assert
        Assert.Contains("runtime error", exception.Message);
        Assert.Equal([null], _notified);
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryConflicts_NotifiesAndThrows()
    {
        // Arrange: the search still finds the version before the save
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        await repository.AddAsync(NewEmployees(2));
        await AddThenSaveUnsearchableAsync();
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));

        // Assert
        Assert.Contains("1 of 3", exception.Message);
        Assert.Equal([null], _notified);
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryFailsForOneDocument_NotifiesAndThrows()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        await repository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, new ScriptPatch("if (ctx._source.name == 'employee 2') { ctx._source.peerReviews = 'unknown'; }")));

        // Assert
        Assert.Contains("1 of 3", exception.Message);
        Assert.Contains("peerReviews", exception.Message);
        Assert.Equal([null], _notified);
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryScriptSkipsDocument_DoesNotThrow()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        await repository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());

        // Act
        long modified = await repository.PatchAllAsync(q => q, new ScriptPatch("if (ctx._source.name == 'employee 2') { ctx.op = 'noop'; }"));

        // Assert
        Assert.Equal(2, modified);
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryTaskIsLost_Throws()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 404, """{"error":{"type":"resource_not_found_exception","reason":"task isn't running and hasn't stored its results"},"status":404}""");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAllAsync_WithUpdateByQuery_KeepsDocumentsHiddenByFilters(bool useConfigureQuery)
    {
        // Arrange
        using var repository = new FilteredLogEventRepository(_faultConfiguration, useConfigureQuery);
        var hidden = await repository.AddAsync(LogEventGenerator.Generate(companyId: "other tenant"), o => o.ImmediateConsistency());
        await repository.AddAsync(LogEventGenerator.Generate(companyId: "tenant"), o => o.ImmediateConsistency());

        // Act
        long modified = await repository.PatchAllAsync(q => q, Set(PatchType.Script, "message", "patched"));

        // Assert
        Assert.Equal(1, modified);
        Assert.NotEqual("patched", (await repository.GetByIdAsync(hidden.Id))?.Message);
    }

    [Fact]
    public async Task PatchAllAsync_WhenPageIsAlwaysRejected_DoesNotSendTheOthers()
    {
        // Arrange
        await _employeeRepository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());
        int bulksBefore = _invoker.CountRequests(HttpMethod.POST, "/_bulk");
        _invoker.Respond(HttpMethod.POST, "/_bulk", 429, """{"error":{"type":"es_rejected_execution_exception","reason":"queue full"},"status":429}""", count: 3);

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.PatchAllAsync(q => q, Set(PatchType.Partial, "name", "patched"), o => o.PageLimit(1).Retry(1)));

        // Assert
        Assert.Equal(2, _invoker.CountRequests(HttpMethod.POST, "/_bulk") - bulksBefore);
    }

    [Fact]
    public async Task PatchAllAsync_WithCachedScriptPatchAndDefaultPipeline_RunsPipeline()
    {
        // Arrange
        await _pipelineRepository.AddAsync(NewEmployees(2), o => o.ImmediateConsistency());

        // Act
        long modified = await _pipelineRepository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "PATCHED"), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(2, modified);
        Assert.All((await _pipelineRepository.GetAllAsync()).Documents, e => Assert.Equal("patched", e.Name));
    }

    /// <summary>The next update by query finds the added document and conflicts with the save.</summary>
    private async Task<Employee> AddThenSaveUnsearchableAsync()
    {
        var employee = await _pipelineRepository.AddAsync(NewEmployees(1)[0], o => o.ImmediateConsistency());
        var response = await _client.Indices.PutSettingsAsync("employees", r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        employee.CompanyName = "saved";
        return await _pipelineRepository.SaveAsync(employee);
    }

    private static List<Employee> NewEmployees(int count)
    {
        return Enumerable.Range(1, count).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), $"employee {i}")).ToList();
    }

    private static Ids GetIds(IEnumerable<IIdentity> documents) => new(documents.Select(d => d.Id));

    private void SaveConcurrently(string id, string companyName)
    {
        var response = _client.UpdateAsync<Employee, object>("employees", id, u => u.Doc(new { companyName })).GetAwaiter().GetResult();
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }

    private void MoveAlias(string alias, string oldIndex, string newIndex)
    {
        var reindexResponse = _client.ReindexAsync(r => r.Source(s => s.Indices(oldIndex)).Dest(d => d.Index(newIndex)).Refresh()).GetAwaiter().GetResult();
        Assert.True(reindexResponse.IsValidResponse, reindexResponse.DebugInformation);
        var aliasResponse = _client.Indices.UpdateAliasesAsync(a => a.Actions(
            r => r.Remove(d => d.Index(oldIndex).Alias(alias)),
            r => r.Add(d => d.Index(newIndex).Alias(alias)))).GetAwaiter().GetResult();
        Assert.True(aliasResponse.IsValidResponse, aliasResponse.DebugInformation);
    }

    /// <summary>Adds children to an index with several shards, where a child can't be found by its ID alone.</summary>
    private async Task<List<Child>> AddChildrenAsync(int count, bool isParentDeleted = false)
    {
        var index = _faultConfiguration.ParentChild;
        await _client.Indices.DeleteAsync(index.VersionedName, TestCancellationToken);
        var response = await _client.Indices.CreateAsync(index.VersionedName, c =>
        {
            index.ConfigureIndex(c);
            c.Settings(s => s.NumberOfReplicas(0).NumberOfShards(3)).AddAlias(index.Name, new Elastic.Clients.Elasticsearch.IndexManagement.Alias());
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        using var parentRepository = new ParentRepository(_faultConfiguration);
        var parent = ParentGenerator.Generate();
        parent.IsDeleted = isParentDeleted;
        await parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        var children = Enumerable.Range(0, count).Select(_ => ChildGenerator.Generate(ObjectId.GenerateNewId().ToString(), parent.Id)).ToList();
        await _childRepository.AddAsync(children, o => o.ImmediateConsistency().Cache());
        _notified.Clear();

        return children;
    }

    private static IPatchOperation Set(PatchType patchType, string field, string value)
    {
        return patchType switch
        {
            PatchType.Action when field is "name" => new ActionPatch<Employee>(e => e.Name = value),
            PatchType.Action when field is "message" => new ActionPatch<LogEvent>(e => e.Message = value),
            PatchType.Action when field is "childProperty" => new ActionPatch<Child>(e => e.ChildProperty = value),
            PatchType.Json => new JsonPatch(new PatchDocument(new AddOperation { Path = field, Value = value })),
            PatchType.Partial => new PartialPatch(new Dictionary<string, object> { [field] = value }),
            PatchType.Script => new ScriptPatch($"ctx._source.{field} = params.value;") { Params = new Dictionary<string, object> { ["value"] = value } },
            _ => throw new ArgumentOutOfRangeException(nameof(patchType))
        };
    }
}
