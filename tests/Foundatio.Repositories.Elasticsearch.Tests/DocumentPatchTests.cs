using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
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
        public List<IRepositoryQuery> NotifiedQueries { get; } = [];
        public List<string?> PublishedIds { get; } = [];

        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<Employee> query)
        {
            InvalidatedQueries.Add(query);
            return base.InvalidateCacheByQueryAsync(query);
        }

        protected override Task SendQueryNotificationsAsync(ChangeType changeType, IRepositoryQuery query, ICommandOptions options)
        {
            NotifiedQueries.Add(query);
            return base.SendQueryNotificationsAsync(changeType, query, options);
        }

        protected override Task PublishChangeTypeMessageAsync(ChangeType changeType, string? id, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
        {
            PublishedIds.Add(id);
            return base.PublishChangeTypeMessageAsync(changeType, id, data, delay);
        }
    }

    /// <summary>Records delays instead of waiting for them.</summary>
    private sealed class SkippedDelayTimeProvider(Action? onDelay = null) : TimeProvider
    {
        public List<TimeSpan> Delays { get; } = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Delays.Add(dueTime);
            onDelay?.Invoke();
            return base.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    private sealed class CompanyLogEventRepository(MyAppElasticConfiguration configuration, string companyId) : DailyLogEventRepository(configuration)
    {
        protected override IRepositoryQuery<LogEvent> NewQuery() => base.NewQuery().Company(companyId);
    }

    /// <summary>Records messages instead of publishing them.</summary>
    private sealed class DelayedNotificationRepository : EmployeeRepository
    {
        public DelayedNotificationRepository(MyAppElasticConfiguration configuration) : base(configuration)
        {
            NotificationDeliveryDelay = TimeSpan.FromMinutes(1);
        }

        public ConcurrentQueue<(string? Id, TimeSpan? Delay)> Messages { get; } = new();

        protected override Task PublishMessageAsync(EntityChanged message, TimeSpan? delay = null)
        {
            Messages.Enqueue((message.Id, delay));
            return Task.CompletedTask;
        }
    }

    private sealed class FailingCacheRepository(MyAppElasticConfiguration configuration) : EmployeeRepository(configuration)
    {
        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<Employee> query) => throw new InvalidOperationException("Cache is down");
    }

    private sealed class ValidatingEmployeeRepository : EmployeeRepository
    {
        private readonly Action<Employee> _validate;

        public ValidatingEmployeeRepository(MyAppElasticConfiguration configuration, Action<Employee> validate, string? pipelineId = null) : base(configuration)
        {
            _validate = validate;
            DefaultPipeline = pipelineId;
        }

        protected override Task ValidateAndThrowAsync(Employee document)
        {
            _validate(document);
            return Task.CompletedTask;
        }
    }

    /// <summary>Requires a field that its reads leave out by default.</summary>
    private sealed class RequiredCompanyLogEventRepository(MyAppElasticConfiguration configuration) : DailyLogEventWithCompanyDefaultExcludeRepository(configuration)
    {
        public int Validations { get; private set; }

        protected override Task ValidateAndThrowAsync(LogEvent document)
        {
            Validations++;
            return document.CompanyId is null ? throw new DocumentValidationException("Company is required") : Task.CompletedTask;
        }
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
        long modified = await PatchAsync(_employeeRepository, employees, patch, o => skipVersionCheck ? o.SkipVersionCheck() : o);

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
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":200,"result":"updated","_version":2,"_seq_no":7,"_primary_term":1 } },
              {"index":{"_index":"employees","_id":"{{employees[1].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } }
            ]}
            """);
        var patch = new ActionPatch<Employee>(e => e.Name = e.Id == employees[2].Id ? throw new InvalidOperationException("Bad document") : "patched");

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => _employeeRepository.PatchAsync(GetIds(employees), patch, o => o.PageLimit(2)));

        // Assert
        Assert.Equal([employees[0].Id], _notified);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[1].Id) && l.Message.Contains("Bad name"));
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
        Assert.Equal([employees[0].Id], exception.Ids);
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
        var exception = await Assert.ThrowsAsync<DocumentException>(() => PatchAsync(_employeeRepository, employees, new ScriptPatch("if (ctx._source.age > 0) { throw new IllegalArgumentException('Bad amount'); }")));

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
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(new Ids(hidden.Id), Set(patchType, "name", "patched")));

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
    [InlineData(PatchType.Action, false, 429, "es_rejected_execution_exception", "queue full")]
    [InlineData(PatchType.Script, true, 429, "es_rejected_execution_exception", "queue full")]
    [InlineData(PatchType.Action, false, 403, "cluster_block_exception", "blocked by: [FORBIDDEN/8/index write (api)];")]
    public async Task PatchAsync_WhenStillRejectedAfterRetries_DoesNotSendTheRest(PatchType patchType, bool usePipeline, int status, string type, string reason)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        string path = usePipeline ? "/_update_by_query" : "/_bulk";
        var employees = NewEmployees(3);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        int requestsBefore = _invoker.CountRequests(HttpMethod.POST, path);
        _invoker.Respond(HttpMethod.POST, path, status, $$"""{"error":{"type":"{{type}}","reason":"{{reason}}"},"status":{{status}}}""", count: 2);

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
        await Assert.ThrowsAsync<DocumentException>(() => PatchAsync(repository, employees, Set(patchType, "name", "patched"), o => o.Retry(0)));

        // Assert
        Assert.Equal("applied", (await repository.GetByIdAsync(employees[0].Id, o => o.Cache()))?.CompanyName);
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
    public async Task PatchAsync_WhenConnectionDropsInTheAnswer_PatchesOnceAndInvalidatesCache(PatchType patchType, bool usePipeline, int count)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        string path = usePipeline ? "/_update_by_query" : "/_bulk";
        var employees = NewEmployees(count);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        int requestsBefore = _invoker.CountRequests(HttpMethod.POST, path);
        _notified.Clear();
        _invoker.DropResponse(HttpMethod.POST, path);

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => PatchAsync(repository, employees, Set(patchType, "name", "patched")));

        // Assert: update by query sends one request per ID, and only the first answer is lost
        Assert.Equal(usePipeline ? count : 1, _invoker.CountRequests(HttpMethod.POST, path) - requestsBefore);
        Assert.Equal(usePipeline ? count - 1 : 0, _notified.Count);
        Assert.All(await repository.GetByIdsAsync(GetIds(employees), o => o.Cache()), e => Assert.Equal("patched", e.Name));
    }

    [Theory]
    [InlineData(1, 502, false)]
    [InlineData(1, null, false)]
    [InlineData(2, 502, false)]
    [InlineData(2, null, false)]
    [InlineData(1, 502, true)]
    [InlineData(1, null, true)]
    [InlineData(2, 502, true)]
    [InlineData(2, null, true)]
    public async Task PatchAsync_WhenAppliedButResponseIsLost_CountsOnce(int count, int? statusCode, bool hasTwoNodes)
    {
        // Arrange
        using var configuration = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { HasTwoNodes = hasTwoNodes };
        var repository = new EmployeeRepository(configuration);
        var employees = NewEmployees(count);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        int writes = configuration.Invoker.CountRequests(HttpMethod.POST, "/_bulk");
        configuration.Invoker.LoseResponse(HttpMethod.POST, "/_bulk", statusCode);

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => PatchAsync(repository, employees, new ActionPatch<Employee>(e => e.Age++)));

        // Assert
        Assert.Equal(hasTwoNodes ? 2 : 1, configuration.Invoker.CountRequests(HttpMethod.POST, "/_bulk") - writes);
        var stored = await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false));
        Assert.Equal(employees.Select(e => (e.Id, e.Age + 1)).Order(), stored.Select(e => (e.Id, e.Age)).Order());
    }

    [Theory]
    [InlineData(PatchType.Json, false)]
    [InlineData(PatchType.Partial, true)]
    public async Task PatchAsync_WhenAppliedButResponseIsLost_SendsOneWrite(PatchType patchType, bool usePipeline)
    {
        // Arrange
        IRepository<Employee> repository = usePipeline ? _pipelineRepository : _employeeRepository;
        var employee = await repository.AddAsync(NewEmployees(1)[0]);
        int writes = _invoker.CountRequests(HttpMethod.POST, "/_bulk");
        _invoker.LoseResponse(HttpMethod.POST, "/_bulk", 502);

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAsync(employee.Id, Set(patchType, "name", "patched")));

        // Assert
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_bulk") - writes);
        Assert.Equal("patched", (await repository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Name);
    }

    [Theory]
    [InlineData(1, 502)]
    [InlineData(2, 502)]
    [InlineData(1, 200)]
    [InlineData(2, 200)]
    [InlineData(1, null)]
    [InlineData(2, null)]
    public async Task PatchAsync_WhenReadFails_Retries(int count, int? statusCode)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var errors = employees.Select(e => $$"""{"_index":"employees","_id":"{{e.Id}}","error":{"type":"no_shard_available_action_exception","reason":"no shard"} }""");
        if (statusCode is null)
            _invoker.DropResponse(HttpMethod.POST, "/_mget");
        else
            _invoker.Respond(HttpMethod.POST, "/_mget", statusCode.Value, statusCode is 200 ? $$"""{"docs":[{{String.Join(",", errors)}}]}""" : "{}");

        // Act
        await PatchAsync(_employeeRepository, employees, new ActionPatch<Employee>(e => e.Age++));

        // Assert
        var stored = await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false));
        Assert.Equal(employees.Select(e => (e.Id, e.Age + 1)).Order(), stored.Select(e => (e.Id, e.Age)).Order());
    }

    [Fact]
    public async Task PatchAsync_WhenReadIsForbidden_DoesNotRetry()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(NewEmployees(1)[0]);
        _invoker.Respond(HttpMethod.POST, "/_mget", 403, """{"error":{"type":"security_exception","reason":"unauthorized"},"status":403}""");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Age++)));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_mget"));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WhenActionThrows_RunsItOnce(int count)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        Action<Employee> action = _ =>
        {
            calls++;
            throw new InvalidOperationException("Bad document");
        };

        // Act & Assert
        await Assert.ThrowsAsync<InvalidOperationException>(() => PatchAsync(_employeeRepository, employees, new ActionPatch<Employee>(action)));
        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WhenDocumentKeepsChanging_RetriesTenTimesByDefault(int count)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        var patch = new ActionPatch<Employee>(e =>
        {
            if (e.Id != employees[0].Id)
                return;

            calls++;
            SaveConcurrently(e.Id, $"concurrent {calls}");
        });

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => PatchAsync(_employeeRepository, employees, patch));
        Assert.Equal(11, calls);
    }

    [Theory]
    [InlineData(PatchType.Action, 1)]
    [InlineData(PatchType.Script, 1)]
    [InlineData(PatchType.Action, 2)]
    [InlineData(PatchType.Script, 2)]
    public async Task PatchAsync_WhenPatchAndCacheFail_ReportsThePatchFailure(PatchType patchType, int count)
    {
        // Arrange
        using var repository = new FailingCacheRepository(_faultConfiguration);
        var employees = NewEmployees(count);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_bulk", 504, "{}");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => PatchAsync(repository, employees, Set(patchType, "name", "patched"), o => o.Retry(0)));
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains("Cache is down"));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WithIds_InvalidatesCustomCacheKeys(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(2);
        employees[0].EmailAddress = "one@example.com";
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        await _employeeRepository.GetByEmailAddressAsync("one@example.com");
        const string emailCacheKey = "Employee:email:one@example.com";
        Assert.True(await _cache.ExistsAsync(emailCacheKey));

        // Act
        await _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"));

        // Assert
        Assert.False(await _cache.ExistsAsync(emailCacheKey));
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
    public async Task PatchAsync_WithIds_RaisesDocumentsChangedAndDelaysNotifications(PatchType patchType, int idCount)
    {
        // Arrange
        using var repository = new DelayedNotificationRepository(_faultConfiguration);
        var employees = NewEmployees(idCount);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Notifications(false));
        List<ChangeType> changes = [];
        repository.DocumentsChanged.AddSyncHandler((_, args) => changes.Add(args.ChangeType));

        // Act
        await repository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal([ChangeType.Saved], changes);
        Assert.Equal(employees.Select(e => ((string?)e.Id, (TimeSpan?)TimeSpan.FromMinutes(1))).Order(), repository.Messages.Order());
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WhenHandlerThrowsAndIdIsMissing_ReportsTheMissingId(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees[1], o => o.ImmediateConsistency());
        _employeeRepository.DocumentsChanged.AddSyncHandler((_, _) => throw new InvalidOperationException("Handler failed"));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched")));

        // Assert
        Assert.Equal(employees[0].Id, exception.Id);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains("Handler failed"));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WhenHandlerThrows_PatchesTheOtherBatches(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int calls = 0;
        _employeeRepository.DocumentsChanged.AddSyncHandler((_, _) => throw new InvalidOperationException($"Handler failed {++calls}"));

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"), o => o.PageLimit(1)));

        // Assert
        Assert.Equal("Handler failed 1", exception.Message);
        Assert.Equal(3, calls);
        Assert.All(await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => Assert.Equal("patched", e.Name));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PatchAsync_WithJsonPatch_SetsDatesLikeASave(int count)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());

        // Act
        await PatchAsync(_employeeRepository, employees, Set(PatchType.Json, "createdUtc", "2999-01-01T00:00:00Z"));

        // Assert
        Assert.All(await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => Assert.Equal(e.UpdatedUtc, e.CreatedUtc));
    }

    [Fact]
    public async Task PatchAsync_WithActionPatch_GivesHandlersTheNewVersion()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(NewEmployees(1)[0]);
        string? version = null;
        _employeeRepository.DocumentsChanged.AddSyncHandler((_, args) => version = args.Documents.Single().Value.Version);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, Set(PatchType.Action, "name", "patched"));

        // Assert
        Assert.NotEqual(employee.Version, version);
        Assert.Equal((await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Version, version);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    public async Task PatchAsync_WhenSearchIsBehindSoftDelete_SkipsTheDeletedDocument(PatchType patchType)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        var response = await _client.UpdateAsync<Employee, object>("employees", employees[0].Id, u => u.Doc(new { isDeleted = true }), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Act
        long modified = await _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal(employees[0].Name, (await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache(false).IncludeSoftDeletes()))?.Name);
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
        long modifiedAlone = await _employeeRepository.PatchAsync(new Ids(employees[0].Id), Set(patchType, "name", "patched again"), o => o.IncludeSoftDeletes(includeSoftDeletes));

        // Assert
        Assert.Equal(includeSoftDeletes ? 2 : 1, modified);
        Assert.Equal(includeSoftDeletes ? 1 : 0, modifiedAlone);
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
    [InlineData(PatchType.Action, 1, 429)]
    [InlineData(PatchType.Json, 1, 429)]
    [InlineData(PatchType.Partial, 1, 429)]
    [InlineData(PatchType.Script, 1, 429)]
    [InlineData(PatchType.Action, 2, 429)]
    [InlineData(PatchType.Json, 2, 429)]
    [InlineData(PatchType.Partial, 2, 429)]
    [InlineData(PatchType.Script, 2, 429)]
    [InlineData(PatchType.Action, 1, 503)]
    [InlineData(PatchType.Action, 2, 503)]
    [InlineData(PatchType.Action, 1, 403)]
    [InlineData(PatchType.Script, 1, 403)]
    [InlineData(PatchType.Action, 2, 403)]
    [InlineData(PatchType.Script, 2, 403)]
    public async Task PatchAsync_WhenRejected_Retries(PatchType patchType, int count, int statusCode)
    {
        // Arrange
        string rejected = statusCode is 403
            ? """{"error":{"type":"cluster_block_exception","reason":"blocked by: [FORBIDDEN/8/index write (api)];"},"status":403}"""
            : $$"""{"error":{"type":"es_rejected_execution_exception","reason":"queue full"},"status":{{statusCode}}}""";
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        if (statusCode is not 403 && patchType is (PatchType.Action or PatchType.Json))
            _invoker.Respond(HttpMethod.POST, "/_mget", statusCode, rejected);
        _invoker.Respond(HttpMethod.POST, "/_bulk", statusCode, rejected);

        // Act
        long modified = await PatchAsync(_employeeRepository, employees, Set(patchType, "name", "patched"));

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
        Assert.SkipWhen(response.ElasticsearchServerError?.Error?.Reason?.Contains("unknown setting [index.disable_sequence_numbers]") is true, "This setting was added in Elasticsearch 9.4");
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
        await Assert.ThrowsAsync<DocumentVersioningNotSupportedException>(() => PatchAsync(repository, employees, patch));

        // Assert
        Assert.Equal(0, calls);
        Assert.DoesNotContain(await repository.GetByIdsAsync(GetIds(employees), o => o.Cache(false)), e => e.Name is "patched");
        Assert.Equal(count, await PatchAsync(repository, employees, patch, o => o.SkipVersionCheck()));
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
        await PatchAsync(_logRepository, logs, new ActionPatch<LogEvent>(l => l.Date = l.Date.AddDays(-3)), o => o.ImmediateConsistency());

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
        long modified = await PatchAsync(_logRepository, logs, Set(patchType, "message", "patched"), o => o.ImmediateConsistency());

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
        long modified = await PatchAsync(_childRepository, children, Set(patchType, "childProperty", "patched"), o => o.ImmediateConsistency());

        // Assert
        var stored = (await _childRepository.GetAllAsync()).Documents;
        Assert.Equal(count, modified);
        Assert.Equal(count, stored.Count);
        Assert.All(stored, c => Assert.Equal("patched", c.ChildProperty));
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
    public async Task PatchAsync_WithChildIdsWithoutRoutingNotYetSearchable_PatchesAll(PatchType patchType, int count)
    {
        // Arrange
        var children = await AddChildrenAsync(count, isSearchable: false);

        // Act
        long modified = await PatchAsync(_childRepository, children, Set(patchType, "childProperty", "patched"));

        // Assert
        Assert.Equal(count, modified);
        var stored = await _childRepository.GetByIdsAsync(new Ids(children.Select(c => new Id(c.Id, c.ParentId))), o => o.Cache(false));
        Assert.Equal(count, stored.Count);
        Assert.All(stored, c => Assert.Equal("patched", c.ChildProperty));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Script)]
    public async Task PatchAsync_WithChildIdWithoutRoutingHiddenByBeforeQuery_ThrowsNotFound(PatchType patchType)
    {
        // Arrange
        var child = (await AddChildrenAsync(1))[0];
        _childRepository.BeforeQuery.AddSyncHandler((_, args) => args.Query.ExcludedId(child.Id));

        // Act & Assert
        await Assert.ThrowsAsync<DocumentNotFoundException>(() => _childRepository.PatchAsync(child.Id, Set(patchType, "childProperty", "patched")));
        Assert.True(await _childRepository.PatchAsync(new Id(child.Id, child.ParentId), Set(patchType, "childProperty", "patched")));
    }

    [Fact]
    public async Task PatchAsync_WithIdWithoutRouting_KeepsStoredRouting()
    {
        // Arrange: the index has one shard, so the document is found without its routing
        var employee = NewEmployees(1)[0];
        var response = await _client.IndexAsync(employee, i => i.Index("employees").Id(employee.Id).Routing("stored"), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, Set(PatchType.Action, "name", "patched"));

        // Assert
        var stored = await _client.GetAsync<Employee>("employees", employee.Id, TestCancellationToken);
        Assert.Equal("patched", stored.Source?.Name);
        Assert.Equal("stored", stored.Routing);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SaveAsync_WithChild_PassesItsOriginal(bool isSearchable)
    {
        // Arrange
        var child = (await AddChildrenAsync(1, isSearchable: isSearchable))[0];
        await _cache.RemoveAllAsync();
        child.ChildProperty = "saved";
        List<string?> originals = [];
        _childRepository.DocumentsSaved.AddSyncHandler((_, args) => originals.AddRange(args.Documents.Select(d => d.Original?.Id)));

        // Act
        await _childRepository.SaveAsync(child, o => o.Originals());

        // Assert
        Assert.Equal([child.Id], originals);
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
        var employees = NewEmployees(12);
        var exception = await Assert.ThrowsAsync<DocumentNotFoundException>(() => _employeeRepository.PatchAsync(GetIds(employees), Set(patchType, "name", "patched")));

        // Assert
        Assert.Null(exception.Id);
        Assert.Equal(employees.Select(e => e.Id).Order(), exception.Ids.Order());
        Assert.Contains("12 documents", exception.Message);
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
        long modified = await _employeeRepository.PatchAllAsync(q => q, patch, o => skipVersionCheck ? o.SkipVersionCheck() : o);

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
        int changes = 0;
        using var subscription = repository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            changes++;
            throw new NotSupportedException();
        });

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() =>
            repository.PatchAllAsync(q => q, Set(patchType, "name", "patched"), o => o.PageLimit(2).UpdateCallback(updatedIds.AddRange)));

        // Assert: both responses report the second document of their page as failed
        string[] successfulIds = [employees[0].Id, employees[2].Id, employees[4].Id];
        Assert.Contains($"2 of 5 documents (ids: {employees[1].Id}, {employees[3].Id})", exception.Message);
        Assert.Contains("Bad name", exception.Message);
        Assert.Equal(successfulIds, _notified);
        Assert.Equal(successfulIds, updatedIds);
        Assert.Equal(1, changes);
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
    public async Task PatchAllAsync_WhenReindexReplacesTheIndexMeanwhile_PatchesTheNewIndex(PatchType patchType)
    {
        // Arrange
        await DeleteWildcardIndicesAsync("employees*");
        var index = new VersionedEmployeeIndex(_configuration, 1);
        await index.ConfigureAsync();
        await new VersionedEmployeeIndex(_configuration, 2).ConfigureAsync();
        var repository = new EmployeeRepository(index);
        var employee = await repository.AddAsync(NewEmployees(1).Single(), o => o.ImmediateConsistency());

        // Act
        long modified = await ReplaceIndexWhileAsync("employees-v1", "employees-v2", ["employees"], () => repository.PatchAllAsync(q => q, Set(patchType, "name", "patched")));

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal("patched", (await repository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Name);
        Assert.False((await _client.Indices.ExistsAsync("employees-v1", TestCancellationToken)).Exists);
    }

    [Theory]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    [InlineData(PatchType.Partial, true)]
    [InlineData(PatchType.Script, true)]
    [InlineData(PatchType.Action, false)]
    [InlineData(PatchType.Partial, false)]
    public async Task PatchAsync_WhenReindexReplacesDailyIndexMeanwhile_PatchesTheNewIndex(PatchType patchType, bool byQuery)
    {
        // Arrange
        var date = DateTimeOffset.UtcNow;
        string oldIndex = _configuration.DailyLogEvents.GetVersionedIndex(date.UtcDateTime, 1), newIndex = _configuration.DailyLogEvents.GetVersionedIndex(date.UtcDateTime, 2);
        string idFromAnotherDay = ObjectId.GenerateNewId(date.UtcDateTime.AddDays(-1)).ToString();
        var logEvent = await _logRepository.AddAsync(LogEventGenerator.Generate(idFromAnotherDay, date: date), o => o.ImmediateConsistency());
        Assert.True((await _client.Indices.CreateAsync(newIndex, TestCancellationToken)).IsValidResponse);

        // Act
        long modified = await ReplaceIndexWhileAsync(oldIndex, newIndex, [_configuration.DailyLogEvents.Name, _configuration.DailyLogEvents.GetIndex(date)],
            () => byQuery ? _logRepository.PatchAllAsync(q => q, Set(patchType, "message", "patched")) : _logRepository.PatchAsync(new Ids(logEvent.Id), Set(patchType, "message", "patched")));

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal("patched", (await _client.GetAsync<LogEvent>(logEvent.Id, g => g.Index(newIndex), TestCancellationToken)).Source?.Message);
        Assert.False((await _client.Indices.ExistsAsync(oldIndex, TestCancellationToken)).Exists);
    }

    [Theory]
    [InlineData(PatchType.Action, true, false)]
    [InlineData(PatchType.Json, true, false)]
    [InlineData(PatchType.Partial, true, false)]
    [InlineData(PatchType.Script, true, false)]
    [InlineData(PatchType.Script, true, true)]
    [InlineData(PatchType.Action, false, true)]
    [InlineData(PatchType.Json, false, true)]
    public async Task PatchAsyncAndPatchAllAsync_WhenQueryNamesAnIndex_PatchTheDocumentThere(PatchType patchType, bool byQuery, bool useBeforeQuery)
    {
        // Arrange: the alias of this day points to version 1, and version 2 has the same document
        var logEvent = await _logRepository.AddAsync(LogEventGenerator.Generate(date: DateTimeOffset.UtcNow), o => o.ImmediateConsistency());
        string alias = _configuration.DailyLogEvents.GetIndex(logEvent), index = _configuration.DailyLogEvents.GetVersionedIndex(logEvent.Date.UtcDateTime, 2);
        await AddToNewIndexAsync(index, logEvent);
        if (useBeforeQuery)
            _logRepository.BeforeQuery.AddSyncHandler((_, args) => args.Query.Index(index));

        // Act
        var patch = Set(patchType, "message", "patched");
        long modified = byQuery
            ? await _logRepository.PatchAllAsync(q => useBeforeQuery ? q : q.Index(index), patch)
            : await _logRepository.PatchAsync(new Ids(logEvent.Id), patch);

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal("patched", (await _client.GetAsync<LogEvent>(logEvent.Id, g => g.Index(index), TestCancellationToken)).Source?.Message);
        Assert.Equal(logEvent.Message, (await _client.GetAsync<LogEvent>(logEvent.Id, g => g.Index(alias), TestCancellationToken)).Source?.Message);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WhenDatedAliasIsMissing_ThrowsAndDoesNotCreateIt(PatchType patchType)
    {
        // Arrange
        var logEvent = await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        string alias = _configuration.DailyLogEvents.GetIndex(logEvent);
        Assert.True((await _client.Indices.DeleteAliasAsync("daily-logevents-v1-*", alias, TestCancellationToken)).IsValidResponse);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.PatchAllAsync(q => q, Set(patchType, "message", "patched")));

        // Assert
        Assert.Contains($"[{alias}]", exception.Message);
        Assert.False((await _client.Indices.ExistsAsync(alias, TestCancellationToken)).Exists);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WhenIndexIsDeletedMeanwhile_ThrowsAndDoesNotCreateIt(PatchType patchType)
    {
        // Arrange: an action runs after the read, and the other patches are one request
        var logEvent = await _logRepository.AddAsync(LogEventGenerator.Generate(), o => o.ImmediateConsistency());
        string alias = _configuration.DailyLogEvents.GetIndex(logEvent);
        void DeleteIndex() => Assert.True(_client.Indices.Delete("daily-logevents-v1-*").IsValidResponse);
        var patch = Set(patchType, "message", "patched");
        if (patchType is PatchType.Action)
            patch = new ActionPatch<LogEvent>(_ => DeleteIndex());
        else
            _logRepository.AfterQuery.AddSyncHandler((_, _) => DeleteIndex());

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _logRepository.PatchAllAsync(q => q, patch));

        // Assert
        Assert.Contains($"[{alias}]", exception.Message);
        Assert.False((await _client.Indices.ExistsAsync(alias, TestCancellationToken)).Exists);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Partial)]
    public async Task PatchAllAsync_WhenIndexNameHasNoDate_PatchesThatIndex(PatchType patchType)
    {
        // Arrange
        string index = $"{_configuration.DailyLogEvents.Name}-v1-restored";
        var logEvent = LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString());
        await AddToNewIndexAsync(index, logEvent, _configuration.DailyLogEvents.Name);

        // Act
        long modified = await _logRepository.PatchAllAsync(q => q, Set(patchType, "message", "patched"));

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal("patched", (await _client.GetAsync<LogEvent>(logEvent.Id, g => g.Index(index), TestCancellationToken)).Source?.Message);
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
        await repository.PatchAllAsync(query, Set(patchType, "name", "patched"), new CommandOptions<Employee>().PageLimit(1));

        // Assert
        Assert.Equal(query.GetFieldConditions(), Assert.Single(repository.InvalidatedQueries).GetFieldConditions());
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
    public async Task PatchAllAsync_WhenLaterPageThrows_CompletesTheOthersAndLogsEarlierFailures()
    {
        // Arrange: the first document fails, the second is patched and the third throws
        using var repository = new OverridingEmployeeRepository(_faultConfiguration);
        var employees = NewEmployees(3);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[{"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } }]}
            """);
        int changes = 0;
        repository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            changes++;
            throw new NotSupportedException();
        });
        var query = new RepositoryQuery<Employee>().FieldCondition(e => e.Name, ComparisonOperator.Contains, "employee");
        var patch = new ActionPatch<Employee>(e =>
        {
            if (String.Equals(e.Id, employees[2].Id))
                throw new InvalidOperationException();

            e.Name = "patched";
        });

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => repository.PatchAllAsync(query, patch, new CommandOptions<Employee>().PageLimit(1)));

        // Assert
        Assert.Contains(repository.InvalidatedQueries, q => q.GetFieldConditions().SequenceEqual(query.GetFieldConditions()));
        Assert.Equal(1, changes);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[0].Id) && l.Message.Contains("Bad name"));
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Partial)]
    public async Task PatchAllAsync_WhenUpdateCallbackCancels_StopsAfterThePage(PatchType patchType)
    {
        // Arrange
        await _employeeRepository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());
        int changes = 0;
        _employeeRepository.DocumentsChanged.AddSyncHandler((_, _) => changes++);

        // Act
        await Assert.ThrowsAsync<OperationCanceledException>(() => _employeeRepository.PatchAllAsync(q => q, Set(patchType, "name", "patched"),
            o => o.PageLimit(1).UpdateCallback(_ => throw new OperationCanceledException())));

        // Assert
        var stored = await _employeeRepository.GetAllAsync(o => o.ImmediateConsistency());
        Assert.Equal(["patched", "employee 2", "employee 3"], stored.Documents.OrderBy(e => e.Id).Select(e => e.Name));
        Assert.Equal(1, changes);
    }

    [Fact]
    public async Task PatchAllAsync_WhenRetryThrows_RaisesDocumentsChangedAndLogsOtherFailures()
    {
        // Arrange: the first document is written, the second one conflicts and throws when it is patched again, and the third one fails
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":200,"result":"updated","_version":2,"_seq_no":7,"_primary_term":1 } },
              {"index":{"_index":"employees","_id":"{{employees[1].Id}}","status":409,"error":{"type":"version_conflict_engine_exception","reason":"conflict"} } },
              {"index":{"_index":"employees","_id":"{{employees[2].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } }
            ]}
            """);
        int changes = 0, attempts = 0;
        _employeeRepository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            changes++;
            throw new NotSupportedException();
        });
        var patch = new ActionPatch<Employee>(e =>
        {
            if (String.Equals(e.Id, employees[1].Id) && ++attempts is 2)
                throw new InvalidOperationException();

            e.Name = "patched";
        });

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => _employeeRepository.PatchAllAsync(q => q, patch));

        // Assert
        Assert.Equal(1, changes);
        Assert.Contains(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[2].Id) && l.Message.Contains("Bad name"));
    }

    [Theory]
    [InlineData(PatchType.Action, true, true)]
    [InlineData(PatchType.Json, true, true)]
    [InlineData(PatchType.Partial, true, true)]
    [InlineData(PatchType.Script, true, true)]
    [InlineData(PatchType.Script, true, false)]
    [InlineData(PatchType.Script, false, false)]
    public async Task PatchAllAsync_WhenSubscriberThrows_PatchesEveryPage(PatchType patchType, bool useCache, bool throwOnEveryPage)
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache);
        await repository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());
        int changes = 0;
        if (throwOnEveryPage)
            repository.BeforePublishEntityChanged.AddSyncHandler((_, _) => throw new NotSupportedException());

        repository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            changes++;
            throw new NotSupportedException();
        });

        // Act
        await Assert.ThrowsAsync<NotSupportedException>(() => repository.PatchAllAsync(q => q, Set(patchType, "name", "patched"), o => o.PageLimit(1)));

        // Assert
        Assert.Equal(1, changes);
        var stored = await repository.GetAllAsync(o => o.ImmediateConsistency());
        Assert.Equal(["patched", "patched", "patched"], stored.Documents.Select(e => e.Name));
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
        int changes = 0;
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        await repository.AddAsync(NewEmployees(2));
        await AddThenSaveUnsearchableAsync();
        repository.DocumentsChanged.AddSyncHandler((_, _) => changes++);
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) =>
        {
            _notified.Add(args.Message.Id);
            throw new NotSupportedException();
        });
        _notified.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));

        // Assert
        Assert.Contains("1 of 3", exception.Message);
        Assert.Contains("ImmediateConsistency()", exception.Message);
        Assert.Equal([null], _notified);
        Assert.Equal(1, changes);
        Assert.Equal(0, _invoker.CountRequests(HttpMethod.POST, "/_refresh"));
    }

    [Fact]
    public async Task PatchAllAsync_WithUpdateByQueryAndImmediateConsistency_PatchesDocumentsSavedJustBefore()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        var employees = NewEmployees(10);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        var saved = employees.Take(3).ToList();
        saved.ForEach(e => e.CompanyName = "saved");
        await repository.SaveAsync(saved);

        // Act
        long modified = await repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched"), o => o.ImmediateConsistency());

        // Assert
        var stored = await repository.GetByIdsAsync(GetIds(employees));
        Assert.Equal(10, modified);
        Assert.All(stored, e => Assert.Equal("patched", e.Name));
        Assert.Equal(3, stored.Count(e => String.Equals(e.CompanyName, "saved")));
    }

    [Fact]
    public async Task PatchAllAsync_WhenDisposedDuringUpdateByQuery_Throws()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        _faultConfiguration.TimeProvider = new SkippedDelayTimeProvider(onDelay: repository.Dispose);
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, GetTask(isCompleted: false));

        // Act & Assert
        await Assert.ThrowsAsync<OperationCanceledException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.GET, "/_tasks/"));
    }

    [Fact]
    public async Task PatchAllAsync_WithNullQuery_ThrowsAndKeepsDocuments()
    {
        // Arrange
        var employee = await _pipelineRepository.AddAsync(NewEmployees(1)[0], o => o.ImmediateConsistency());
        var patch = Set(PatchType.Script, "name", "patched");

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _pipelineRepository.PatchAllAsync((IRepositoryQuery)null!, patch));
        await Assert.ThrowsAsync<ArgumentNullException>("query", () => _pipelineRepository.PatchAllAsync((RepositoryQueryDescriptor<Employee>)null!, patch));
        Assert.Equal(employee.Name, (await _pipelineRepository.GetByIdAsync(employee.Id))?.Name);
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
    public async Task PatchAllAsync_WhenUpdateByQueryIsCancelledBeforeTheFirstBatch_Throws()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, """
            {"completed":true,"task":{"node":"n","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"cancelled":false,"headers":{},
              "status":{"total":0,"updated":0,"created":0,"deleted":0,"batches":0,"version_conflicts":0,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"canceled":"by user request","throttled_until_millis":0} },
              "response":{"took":1,"timed_out":false,"total":0,"updated":0,"created":0,"deleted":0,"batches":0,"version_conflicts":0,"noops":0,"canceled":"by user request","failures":[]} }
            """);

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));

        // Assert
        Assert.Contains("cancelled", exception.Message);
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

    [Fact]
    public async Task PatchAllAsync_WhileUpdateByQueryRuns_ChecksSoonAndThenOncePerSecond()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        var timeProvider = new SkippedDelayTimeProvider();
        _faultConfiguration.TimeProvider = timeProvider;
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, GetTask(isCompleted: false), count: 9);
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, GetTask(isCompleted: true));

        // Act
        long modified = await repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched"));

        // Assert
        Assert.Equal(3, modified);
        Assert.Equal([10, 20, 40, 80, 160, 320, 640, 1000, 1000], timeProvider.Delays.Select(d => d.TotalMilliseconds));
    }

    [Fact]
    public async Task PatchAllAsync_WhenSomeUpdateByQueryChecksFail_KeepsWaiting()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        _faultConfiguration.TimeProvider = new SkippedDelayTimeProvider();
        for (int i = 0; i < 2; i++)
        {
            _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, GetTask(isCompleted: false), count: 25);
            _invoker.Respond(HttpMethod.GET, "/_tasks/", 500, "{}", count: 19);
        }

        _invoker.Respond(HttpMethod.GET, "/_tasks/", 200, GetTask(isCompleted: true));

        // Act & Assert
        Assert.Equal(3, await repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
    }

    [Fact]
    public async Task PatchAllAsync_WhenConnectionDropsDuringUpdateByQueryCheck_ChecksAgain()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        await repository.AddAsync(NewEmployees(2), o => o.ImmediateConsistency());
        _invoker.DropResponse(HttpMethod.GET, "/_tasks/");

        // Act & Assert
        Assert.Equal(2, await repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
    }

    [Fact]
    public async Task PatchAllAsync_WhenConnectionDropsAsUpdateByQueryStarts_ThrowsAndDoesNotPatchAgain()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        _invoker.DropResponse(HttpMethod.POST, "/_update_by_query");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
        Assert.Equal(1, _invoker.CountRequests(HttpMethod.POST, "/_update_by_query"));
    }

    [Fact]
    public async Task PatchAllAsync_WhenUpdateByQueryChecksKeepFailing_Throws()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        var timeProvider = new SkippedDelayTimeProvider();
        _faultConfiguration.TimeProvider = timeProvider;
        _invoker.Respond(HttpMethod.GET, "/_tasks/", 500, "{}", count: 20);

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAllAsync(q => q, Set(PatchType.Script, "name", "patched")));
        Assert.Equal([.. Enumerable.Repeat(1, 5), .. Enumerable.Repeat(5, 14)], timeProvider.Delays.Select(d => (int)d.TotalSeconds));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PatchAllAsync_WithUpdateByQuery_KeepsDocumentsHiddenByFilters(bool useConfigureQuery)
    {
        // Arrange
        using var repository = new FilteredLogEventRepository(_faultConfiguration, useConfigureQuery);
        var hidden = await repository.AddAsync(LogEventGenerator.Generate(companyId: "other tenant"), o => o.ImmediateConsistency());
        var found = await repository.AddAsync(LogEventGenerator.Generate(companyId: "tenant"), o => o.ImmediateConsistency());
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));
        var query = new RepositoryQuery<LogEvent>().Id(hidden.Id, found.Id);

        // Act
        long modified = await repository.PatchAllAsync(query, Set(PatchType.Script, "message", "patched"));

        // Assert
        Assert.Equal(1, modified);
        Assert.Equal([found.Id], _notified);
        Assert.Single(query.Values);
        Assert.Equal(2, query.GetIds().Count);
        Assert.NotEqual("patched", (await repository.GetByIdAsync(hidden.Id))?.Message);
    }

    [Fact]
    public async Task PatchAllAsync_WithUpdateByQueryAndIds_NotifiesWithTheOtherConditionsOfTheQuery()
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache: false);
        var employees = NewEmployees(3);
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        var query = new RepositoryQuery<Employee>().Id(employees[0].Id, employees[1].Id).FieldEquals(e => e.Name, "employee 2");

        // Act
        await repository.PatchAllAsync(query, Set(PatchType.Script, "name", "patched"));

        // Assert
        var notifiedQuery = Assert.Single(repository.NotifiedQueries);
        Assert.Equal([employees[1].Id], notifiedQuery.GetIds());
        Assert.Equal(query.GetFieldConditions(), notifiedQuery.GetFieldConditions());
        Assert.Equal(2, query.GetIds().Count);
    }

    [Theory]
    [InlineData(PatchType.Action, true)]
    [InlineData(PatchType.Json, true)]
    [InlineData(PatchType.Partial, true)]
    [InlineData(PatchType.Script, true)]
    [InlineData(PatchType.Script, false)]
    public async Task PatchAllAsync_WithTypedBeforeQueryHandler_KeepsHiddenDocumentsAndQuery(PatchType patchType, bool useCache)
    {
        // Arrange
        using var repository = new OverridingEmployeeRepository(_faultConfiguration, useCache);
        var employees = NewEmployees(3);
        employees.ForEach(e => e.CompanyId = "tenant");
        employees[0].CompanyId = "other tenant";
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        repository.BeforeQuery.AddSyncHandler((_, args) =>
        {
            if (args.Query is IRepositoryQuery<Employee> typedQuery)
                typedQuery.FieldEquals(e => e.CompanyId, "tenant");
        });
        var query = new RepositoryQuery<Employee>().FieldEquals(e => e.IsDeleted, false);

        // Act
        long modified = await repository.PatchAllAsync(query, Set(patchType, "name", "patched"));

        // Assert
        Assert.Equal(2, modified);
        Assert.Single(query.GetFieldConditions());
        Assert.Equal("employee 1", (await repository.GetByIdAsync(employees[0].Id))?.Name);
    }

    [Theory]
    [InlineData(PatchType.Action)]
    [InlineData(PatchType.Json)]
    [InlineData(PatchType.Partial)]
    [InlineData(PatchType.Script)]
    public async Task PatchAllAsync_WithRoutedChildren_PatchesAll(PatchType patchType)
    {
        // Arrange
        await AddChildrenAsync(2);

        // Act
        long modified = await _childRepository.PatchAllAsync(q => q, Set(patchType, "childProperty", "patched"), o => o.ImmediateConsistency());

        // Assert
        var stored = (await _childRepository.GetAllAsync()).Documents;
        Assert.Equal(2, modified);
        Assert.Equal(2, stored.Count);
        Assert.All(stored, c => Assert.Equal("patched", c.ChildProperty));
    }

    [Theory]
    [InlineData(429, "es_rejected_execution_exception", "queue full")]
    [InlineData(403, "cluster_block_exception", "blocked by: [FORBIDDEN/8/index write (api)];")]
    public async Task PatchAllAsync_WhenPageIsAlwaysRejected_DoesNotSendTheOthers(int status, string type, string reason)
    {
        // Arrange
        await _employeeRepository.AddAsync(NewEmployees(3), o => o.ImmediateConsistency());
        int bulksBefore = _invoker.CountRequests(HttpMethod.POST, "/_bulk");
        _invoker.Respond(HttpMethod.POST, "/_bulk", status, $$"""{"error":{"type":"{{type}}","reason":"{{reason}}"},"status":{{status}}}""", count: 3);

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

    [Theory]
    [InlineData(1, false)]
    [InlineData(3, false)]
    [InlineData(3, true)]
    public async Task PatchAsync_WhenActionMakesDocumentInvalid_ThrowsWithoutWritingOrRetrying(int count, bool byQuery)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var validated = new List<string>();
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            validated.Add(e.Id);
            if (String.Equals(e.Id, employees[^1].Id))
                throw new DocumentValidationException($"{e.Name} is not valid");
        });

        var patch = new ActionPatch<Employee>(e =>
        {
            if (e.Name is "employee 2")
                return false;

            e.Name = "patched";
            return true;
        });

        // Act
        var exception = await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, patch, byQuery));

        // Assert: the unmodified document isn't validated
        Assert.Equal("patched is not valid", exception.Message);
        Assert.Equal(employees.Where(e => e.Name is not "employee 2").Select(e => e.Id), validated);
        Assert.Equal(count is 1 ? 0 : 1, Log.LogEntries.Count(l => l.LogLevel is LogLevel.Warning && l.Message.Contains(employees[^1].Id)));
        var stored = await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false));
        Assert.Equal(employees.Select(e => e.Name), stored.Select(e => e.Name).Order());
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task PatchAsync_WhenDocumentIsSavedDuringValidation_ValidatesTheNewVersion(int count, bool byQuery)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var validatedCompanies = new List<string?>();
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            if (!String.Equals(e.Id, employees[0].Id))
                return;

            validatedCompanies.Add(e.CompanyName);
            if (validatedCompanies.Count is 1)
                SaveConcurrently(e.Id, "concurrent");
        });

        // Act
        long modified = await PatchAsync(repository, employees, Set(PatchType.Action, "name", "patched"), byQuery);

        // Assert
        Assert.Equal(count, modified);
        Assert.Equal([employees[0].CompanyName, "concurrent"], validatedCompanies);
        var stored = await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache(false));
        Assert.Equal("patched", stored?.Name);
        Assert.Equal("concurrent", stored?.CompanyName);
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task PatchAsync_WithInvalidDocuments_OnlyValidatesActionPatchesUnlessSkipped(int count, bool byQuery)
    {
        // Arrange: with a pipeline, the repository also applies partial patches itself
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, _ => throw new DocumentValidationException("Invalid"), PipelineId);
        var patch = Set(PatchType.Action, "name", "patched");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, patch, byQuery));
        Assert.Equal(count, await PatchAsync(repository, employees, patch, byQuery, o => o.SkipValidation()));
        Assert.Equal(0, await PatchAsync(repository, employees, new ActionPatch<Employee>(_ => false), byQuery));
        Assert.Equal(count, await PatchAsync(repository, employees, Set(PatchType.Json, "name", "patched"), byQuery));
        Assert.Equal(count, await PatchAsync(repository, employees, Set(PatchType.Partial, "name", "patched"), byQuery));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsync_WhenDocumentIsInvalidAfterConflict_ReportsTheWrittenDocuments(bool byQuery)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        int validations = 0;
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            if (!String.Equals(e.Id, employees[1].Id))
                return;

            if (++validations is 2)
                throw new DocumentValidationException("Invalid");

            SaveConcurrently(e.Id, "concurrent");
        });
        _notified.Clear();
        repository.BeforePublishEntityChanged.AddSyncHandler((_, args) => _notified.Add(args.Message.Id));

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, Set(PatchType.Action, "name", "patched"), byQuery));

        // Assert
        Assert.Equal(2, validations);
        Assert.Equal([employees[0].Id], _notified);
        Assert.Equal("patched", (await _employeeRepository.GetByIdAsync(employees[0].Id, o => o.Cache()))?.Name);
        Assert.Equal("concurrent", (await _employeeRepository.GetByIdAsync(employees[1].Id, o => o.Cache()))?.CompanyName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsync_WhenDocumentIsInvalidAfterAnotherFailed_LogsTheFailure(bool byQuery)
    {
        // Arrange: the first document fails, and the second one conflicts and is invalid when it is patched again
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$"""
            {"errors":true,"took":1,"items":[
              {"index":{"_index":"employees","_id":"{{employees[0].Id}}","status":400,"error":{"type":"document_parsing_exception","reason":"Bad name"} } },
              {"index":{"_index":"employees","_id":"{{employees[1].Id}}","status":409,"error":{"type":"version_conflict_engine_exception","reason":"conflict"} } }
            ]}
            """);
        int validations = 0;
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, _ =>
        {
            if (++validations is 3)
                throw new DocumentValidationException("Invalid");
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, Set(PatchType.Action, "name", "patched"), byQuery));

        // Assert
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[0].Id) && l.Message.Contains("Bad name"));
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task PatchAsync_WhenValidationLosesItsConnection_StopsWithTheOriginalException(int count, bool byQuery)
    {
        // Arrange
        var employees = NewEmployees(count);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        int validations = 0;
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            validations++;
            _invoker.DropResponse(HttpMethod.GET, "/_doc/");
            _faultConfiguration.Client.GetAsync<Employee>("employees", e.Id).GetAwaiter().GetResult();
        });

        // Act
        await Assert.ThrowsAsync<UnexpectedTransportException>(() => PatchAsync(repository, employees, Set(PatchType.Action, "name", "patched"), byQuery, o => o.PageLimit(1)));

        // Assert
        Assert.Equal(1, validations);
        var stored = await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache(false));
        Assert.Equal(employees.Select(e => e.Name), stored.Select(e => e.Name).Order());
    }

    [Theory]
    [InlineData(PatchType.Action, 1, false, 0)]
    [InlineData(PatchType.Action, 2, false, 1)]
    [InlineData(PatchType.Action, 1, true, 1)]
    [InlineData(PatchType.Action, 2, true, 1)]
    [InlineData(PatchType.Json, 1, false, 0)]
    [InlineData(PatchType.Json, 2, false, 1)]
    [InlineData(PatchType.Json, 1, true, 1)]
    [InlineData(PatchType.Json, 2, true, 1)]
    public async Task PatchAsync_WhenPatchThrows_LogsTheDocumentUnlessPatchedByItsId(PatchType patchType, int count, bool byQuery, int expectedEntries)
    {
        // Arrange: only the last document has another name
        var employees = NewEmployees(count);
        employees[^1].Name = "other";
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        IPatchOperation patch = patchType is PatchType.Json
            ? new JsonPatch(new PatchDocument(new TestOperation { Path = "/name", Value = "employee 1" }))
            : new ActionPatch<Employee>(e => e.Age = e.Name is "employee 1" ? 40 : throw new InvalidOperationException("Not employee 1"));

        // Act
        var exception = await Assert.ThrowsAnyAsync<Exception>(() => PatchAsync(_employeeRepository, employees, patch, byQuery));

        // Assert
        var entries = Log.LogEntries.Where(l => l.LogLevel >= LogLevel.Warning && l.Message.Contains(employees[^1].Id)).ToList();
        Assert.Equal(expectedEntries, entries.Count);
        Assert.All(entries, l => Assert.Same(exception, l.Exception));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task PatchAsync_WhenPatchStopsAndAnotherDocumentCannotBeRead_LogsTheFailure(bool byQuery, bool actionThrows)
    {
        // Arrange
        var employees = NewEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _invoker.Respond(HttpMethod.POST, "/_mget", 200, $$"""
            {"docs":[
              {"_index":"employees","_id":"{{employees[0].Id}}","found":true,"_version":1,"_seq_no":1,"_primary_term":1,"_source":{"id":"{{employees[0].Id}}","name":"employee 1"} },
              {"_index":"employees","_id":"{{employees[1].Id}}","error":{"type":"no_shard_available_action_exception","reason":"no shard"} }
            ]}
            """);
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, _ => throw new DocumentValidationException("Invalid"));
        var patch = new ActionPatch<Employee>(e => e.Name = actionThrows ? throw new DocumentValidationException("Invalid") : "patched");

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, patch, byQuery));

        // Assert
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains(employees[1].Id) && l.Message.Contains("no shard"));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(11)]
    public async Task PatchAsync_WhenDocumentIsInvalidAndOthersAreMissing_LogsTheMissingIds(int missing)
    {
        // Arrange
        var employees = NewEmployees(missing + 2);
        await _employeeRepository.AddAsync(employees.Skip(missing), o => o.ImmediateConsistency());
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            if (String.Equals(e.Id, employees[^1].Id))
                throw new DocumentValidationException("Invalid");
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => repository.PatchAsync(GetIds(employees), Set(PatchType.Action, "name", "patched")));

        // Assert
        Assert.Single(Log.LogEntries, l => l.LogLevel is LogLevel.Error && l.Message.Contains($"after {missing} of {employees.Count} documents") && l.Message.Contains($"{employees[0].Id} (NotFound)"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsync_WhenDocumentInLaterBatchIsInvalid_ReportsEarlierBatchesAndStops(bool byQuery)
    {
        // Arrange
        var employees = NewEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency().Cache());
        using var repository = new ValidatingEmployeeRepository(_faultConfiguration, e =>
        {
            if (String.Equals(e.Id, employees[1].Id))
                throw new DocumentValidationException("Invalid");
        });
        int changes = 0;
        repository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            changes++;
            throw new NotSupportedException();
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => PatchAsync(repository, employees, Set(PatchType.Action, "name", "patched"), byQuery, o => o.PageLimit(1)));

        // Assert
        Assert.Equal(1, changes);
        var stored = await _employeeRepository.GetByIdsAsync(GetIds(employees), o => o.Cache());
        Assert.Equal(["employee 2", "employee 3", "patched"], stored.Select(e => e.Name).Order());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsync_WithExcludedFields_ValidatesTheCompleteDocument(bool byQuery)
    {
        // Arrange
        using var repository = new RequiredCompanyLogEventRepository(_faultConfiguration);
        var logs = new List<LogEvent> { LogEventGenerator.Generate(companyId: "company"), LogEventGenerator.Generate(companyId: "company") };
        await _logRepository.AddAsync(logs, o => o.ImmediateConsistency());
        var patch = Set(PatchType.Action, "message", "patched");

        // Act
        long modified = byQuery
            ? await repository.PatchAllAsync(q => q.Company("company").Exclude(l => l.CompanyId), patch)
            : await repository.PatchAsync(GetIds(logs), patch);

        // Assert
        Assert.Equal(2, modified);
        Assert.Equal(2, repository.Validations);
        var stored = await _logRepository.GetByIdsAsync(GetIds(logs), o => o.Cache(false));
        Assert.All(stored, l => Assert.Equal(("patched", "company"), (l.Message, l.CompanyId)));
    }

    /// <summary>The next update by query finds the added document and conflicts with the save.</summary>
    private async Task<Employee> AddThenSaveUnsearchableAsync()
    {
        var employee = await _pipelineRepository.AddAsync(NewEmployees(1)[0], o => o.ImmediateConsistency());
        await DisableRefreshAsync();
        employee.CompanyName = "saved";
        return await _pipelineRepository.SaveAsync(employee);
    }

    private async Task DisableRefreshAsync()
    {
        var response = await _client.Indices.PutSettingsAsync("employees", r => r.Settings(s => s.RefreshInterval(Duration.MinusOne)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Waits for a scheduled refresh that is still running, which could otherwise make the next write searchable.
        await _client.Indices.RefreshAsync("employees", TestCancellationToken);
    }

    private static string GetTask(bool isCompleted)
    {
        return $$"""
            {"completed":{{(isCompleted ? "true" : "false")}},"task":{"node":"n","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{},
              "status":{"total":3,"updated":3,"created":0,"deleted":0,"batches":1,"version_conflicts":0,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0} } }
            """;
    }

    private static List<Employee> NewEmployees(int count)
    {
        return Enumerable.Range(1, count).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), $"employee {i}")).ToList();
    }

    private static Ids GetIds(IEnumerable<IIdentity> documents) => new(documents.Select(d => d.Id));

    /// <summary>Patches a single document by its ID and several with a list.</summary>
    private static async Task<long> PatchAsync<T>(IRepository<T> repository, IReadOnlyList<T> documents, IPatchOperation patch, CommandOptionsDescriptor<T>? options = null) where T : class, IIdentity, new()
    {
        if (documents.Count is 1)
            return await repository.PatchAsync(documents[0].Id, patch, options) ? 1 : 0;

        return await repository.PatchAsync(GetIds(documents), patch, options);
    }

    private static Task<long> PatchAsync(EmployeeRepository repository, IReadOnlyList<Employee> employees, IPatchOperation patch, bool byQuery, CommandOptionsDescriptor<Employee>? options = null)
    {
        return byQuery ? repository.PatchAllAsync(q => q, patch, options) : PatchAsync(repository, employees, patch, options);
    }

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
    private async Task<List<Child>> AddChildrenAsync(int count, bool isParentDeleted = false, bool isSearchable = true)
    {
        var index = _faultConfiguration.ParentChild;
        await _client.Indices.DeleteAsync(index.VersionedName, TestCancellationToken);
        var response = await _client.Indices.CreateAsync(index.VersionedName, c =>
        {
            index.ConfigureIndex(c);
            c.Settings(s => s.NumberOfReplicas(0).NumberOfShards(3).RefreshInterval(Duration.MinusOne)).AddAlias(index.Name, new Elastic.Clients.Elasticsearch.IndexManagement.Alias());
        }, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        using var parentRepository = new ParentRepository(_faultConfiguration);
        var parent = ParentGenerator.Generate();
        parent.IsDeleted = isParentDeleted;
        await parentRepository.AddAsync(parent, o => o.ImmediateConsistency());
        var children = Enumerable.Range(0, count).Select(_ => ChildGenerator.Generate(ObjectId.GenerateNewId().ToString(), parent.Id)).ToList();
        await _childRepository.AddAsync(children, o => o.Consistency(isSearchable ? Consistency.Immediate : Consistency.Eventual).Cache());
        _notified.Clear();

        return children;
    }

    private async Task AddToNewIndexAsync(string index, LogEvent logEvent, params string[] aliases)
    {
        var response = await _client.Indices.CreateAsync(index, i => i
            .Aliases(aliases.ToDictionary(a => (Name)a, _ => new Elastic.Clients.Elasticsearch.IndexManagement.Alias()))
            .Mappings(m => m.Properties(new Properties { ["id"] = new KeywordProperty() })), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        Assert.True((await _client.IndexAsync(logEvent, i => i.Index(index).Refresh(Refresh.True), TestCancellationToken)).IsValidResponse);
    }

    /// <summary>Blocks writes to the old index so that the patch finds its documents there, and then switches like a reindex.</summary>
    private async Task<long> ReplaceIndexWhileAsync(string oldIndex, string newIndex, string[] aliases, Func<Task<long>> patchAsync)
    {
        Assert.True((await _client.Indices.AddBlockAsync(oldIndex, IndicesBlockOptions.Write, TestCancellationToken)).IsValidResponse);
        var patch = patchAsync();
        await Task.Delay(500, TestCancellationToken);
        Assert.False(patch.IsCompleted);

        Assert.True((await _client.ReindexAsync(r => r.Source(s => s.Indices(oldIndex)).Dest(d => d.Index(newIndex)).Refresh(true), TestCancellationToken)).IsValidResponse);
        var actions = aliases.Select(a => new IndexUpdateAliasesAction { Add = new AddAction { Index = newIndex, Alias = a } }).Append(new IndexUpdateAliasesAction { RemoveIndex = new RemoveIndexAction { Index = oldIndex } });
        Assert.True((await _client.Indices.UpdateAliasesAsync(a => a.Actions(actions.ToList()), TestCancellationToken)).IsValidResponse);
        return await patch;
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
