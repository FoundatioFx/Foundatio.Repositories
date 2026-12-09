using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Transport;
using Foundatio.AsyncEx;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Xunit;
using HttpMethod = Elastic.Transport.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// How every write reports failures: what is retried, which exception wins, and that successes are always notified and
/// invalidated before the failure is thrown.
/// </summary>
public sealed class WriteFailureTests : ElasticRepositoryTestBase
{
    private readonly IEmployeeRepository _employeeRepository;

    public WriteFailureTests(ITestOutputHelper output) : base(output)
    {
        _employeeRepository = new EmployeeRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    private (EmployeeRepository Repository, FaultInjectingRequestInvoker Invoker, MyAppElasticConfiguration Configuration) CreateFaultInjectingRepository()
    {
        var invoker = new FaultInjectingRequestInvoker(new HttpRequestInvoker());
        var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { RequestInvoker = invoker };
        return (new EmployeeRepository(configuration), invoker, configuration);
    }

    private Task ChangeNameOutsideRepositoryAsync(string id, string name)
    {
        return _client.UpdateAsync<Employee, object>(_configuration.Employees.Name, id, u => u.Doc(new { name }).Refresh(Elastic.Clients.Elasticsearch.Refresh.True), TestCancellationToken);
    }

    [Theory]
    [InlineData(502)]
    [InlineData(504)]
    public async Task SaveAsync_WithGatewayError_IsNotRetried(int statusCode)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(1, statusCode, HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act
        employee.Name = "not saved";
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.SaveAsync(employee, o => o.Cache(false)));

        // Assert
        Assert.Contains(employee.Id, exception.Message);
        Assert.Equal(1, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
    }

    [Fact]
    public async Task SaveAsync_WithTimeoutAfterSend_IsNotRetried()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.ThrowNext(1, new TaskCanceledException("The request timed out", new TimeoutException()), HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act
        employee.Name = "not saved";
        await Assert.ThrowsAsync<DocumentException>(() => repository.SaveAsync(employee, o => o.Cache(false)));

        // Assert
        Assert.Equal(1, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
    }

    [Fact]
    public async Task SaveAsync_WithConnectionRefused_RetriesBecauseNothingWasSent()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.ThrowNext(1, new HttpRequestException(HttpRequestError.ConnectionError, "Connection refused"), HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act
        employee.Name = "saved after reconnect";
        await repository.SaveAsync(employee, o => o.Cache(false));

        // Assert
        Assert.Equal(2, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
        Assert.Equal("1:1", employee.Version);
    }

    [Theory]
    [InlineData("JsonPatch")]
    [InlineData("ScriptPatch")]
    public async Task PatchAsync_WithIfVersionAndTransientFailureThenConcurrentWrite_ThrowsConflict(string patchType)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        string? expected = employee.Version;
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        string path = patchType is "JsonPatch" ? "_bulk" : $"/_update/{employee.Id}";
        invoker.FailNext(1, 429, HttpMethod.POST, path, () => ChangeNameOutsideRepositoryAsync(employee.Id, "concurrent"));
        IPatchOperation patch = patchType is "JsonPatch"
            ? new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "companyName", Value = "Patched" }))
            : new ScriptPatch("ctx._source.companyName = 'Patched';");

        // Act
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAsync(employee.Id, patch, o => o.IfVersion(expected)));

        // Assert
        Assert.Equal(2, invoker.CountRequests(HttpMethod.POST, path));
        Assert.True(invoker.CountRequests(HttpMethod.POST, "_mget") <= 1, "An expected version must never re-read the document.");
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(current);
        Assert.Equal("concurrent", current.Name);
        Assert.NotEqual("Patched", current.CompanyName);
    }

    [Fact]
    public async Task PatchAsync_WithIfVersionOnNonVersionedEntity_ChecksTheVersion()
    {
        // Arrange
        var repository = new IdentityRepository(_configuration);
        var identity = await repository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        var response = await _client.GetAsync<Identity>(new Elastic.Clients.Elasticsearch.GetRequest(_configuration.Identities.Name, identity.Id), TestCancellationToken);
        string version = $"{response.PrimaryTerm}:{response.SeqNo}";
        await _client.IndexAsync(identity, i => i.Index(_configuration.Identities.Name).Id(identity.Id).Refresh(Elastic.Clients.Elasticsearch.Refresh.True), TestCancellationToken);

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAsync(identity.Id, new ActionPatch<Identity>(i => i.Id = i.Id), o => o.IfVersion(version)));
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAsync(identity.Id, new ScriptPatch("ctx._source.id = ctx._source.id;"), o => o.IfVersion(version)));
        await Assert.ThrowsAsync<ArgumentException>(() => repository.PatchAsync(identity.Id, new ScriptPatch("ctx._source.id = ctx._source.id;"), o => o.IfVersion(version).SkipVersionCheck()));
        await Assert.ThrowsAsync<ArgumentException>(() => repository.PatchAsync(new[] { identity.Id }, new ScriptPatch("ctx._source.id = ctx._source.id;"), o => o.IfVersion(version)));
    }

    [Fact]
    public async Task PatchAsync_JsonPatchTargetingPublicVersion_PreservesConcurrencyMetadata()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var patch = new JsonPatch(new PatchDocument(
            new ReplaceOperation { Path = "/version", Value = "9:9" },
            new ReplaceOperation { Path = "/name", Value = "patched" }));

        // Act & Assert
        Assert.True(await _employeeRepository.PatchAsync(employee.Id, patch, o => o.ImmediateConsistency()));
        Assert.Equal(1, await _employeeRepository.PatchAllAsync(q => q.Id(employee.Id), patch, o => o.ImmediateConsistency()));
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(current);
        Assert.Equal("patched", current.Name);
        Assert.NotEqual("9:9", current.Version);
        Assert.True(current.GetElasticVersion() > employee.GetElasticVersion());
    }

    [Fact]
    public async Task PatchAsync_JsonPatchWithTransientReadFailure_RetriesTheRead()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(1, 503, HttpMethod.POST, "_mget");

        // Act
        bool modified = await repository.PatchAsync(employee.Id, new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "companyName", Value = "Patched" })));

        // Assert
        Assert.True(modified);
        Assert.Equal(2, invoker.CountRequests(HttpMethod.POST, "_mget"));
    }

    [Fact]
    public async Task PatchAsyncIds_WithMultiGetItemErrorDuringConflictRetry_ReportsErrorNotMissing()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.BeforeNextBulk(() => ChangeNameOutsideRepositoryAsync(employees[0].Id, "concurrent"));
        invoker.FailFirstDocOfNextMultiGet("no_shard_available_action_exception", "shard unavailable");

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.PatchAsync(employees.Select(e => e.Id).ToArray(), new ActionPatch<Employee>(e => e.CompanyName = "Patched"), o => o.ImmediateConsistency()));

        // Assert
        Assert.IsNotType<DocumentNotFoundException>(exception);
        Assert.Contains("shard unavailable", exception.Message);
        Assert.Equal(1, invoker.CountRequests(HttpMethod.POST, "_mget"));
        var results = await _employeeRepository.GetByIdsAsync(employees.Select(e => e.Id).ToArray(), o => o.Cache(false));
        Assert.Equal(2, results.Count(e => e.CompanyName == "Patched"));
    }

    [Fact]
    public async Task PatchAsyncIds_WhenOneScriptFails_NotifiesTheOthersAndThrows()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(4);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        string failId = employees[1].Id;
        var script = new ScriptPatch("if (ctx._id == params.failId) { throw new IllegalArgumentException('boom'); } ctx._source.companyName = 'Patched';")
        {
            Params = new Dictionary<string, object> { ["failId"] = failId }
        };
        _messageBus.ResetMessagesSent();

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.PatchAsync(employees.Select(e => e.Id).ToArray(), script, o => o.ImmediateConsistency()));

        // Assert
        Assert.Contains(failId, exception.Message);
        Assert.Equal(3, _messageBus.MessagesSent);
        var results = await _employeeRepository.GetByIdsAsync(employees.Select(e => e.Id).ToArray(), o => o.Cache(false));
        Assert.All(results, e => Assert.Equal(e.Id == failId ? employees[1].CompanyName : "Patched", e.CompanyName));
    }

    [Fact]
    public async Task RemoveAsync_WithConcurrentDeleteForSingleAndBulk_CountsAsRemoved()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        foreach (var employee in employees)
            await _client.DeleteAsync(new Elastic.Clients.Elasticsearch.DeleteRequest(_configuration.Employees.Name, employee.Id) { Refresh = Elastic.Clients.Elasticsearch.Refresh.True }, TestCancellationToken);

        var removed = new List<string>();
        var changed = new List<string>();
        _employeeRepository.DocumentsRemoved.AddSyncHandler((o, args) => removed.AddRange(args.Documents.Select(d => d.Id)));
        _employeeRepository.DocumentsChanged.AddSyncHandler((o, args) => changed.AddRange(args.Documents.Select(d => d.Value.Id)));
        _messageBus.ResetMessagesSent();

        // Act & Assert
        await _employeeRepository.RemoveAsync(employees[0], o => o.ImmediateConsistency());
        await _employeeRepository.RemoveAsync(employees.Skip(1).ToList(), o => o.ImmediateConsistency());

        Assert.Empty(removed);
        Assert.Empty(changed);
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task RemoveAsync_WithSomeAlreadyDeletedDocuments_RaisesRemovedOnlyForDocumentsItDeleted()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        await _client.DeleteAsync(new Elastic.Clients.Elasticsearch.DeleteRequest(_configuration.Employees.Name, employees[1].Id) { Refresh = Elastic.Clients.Elasticsearch.Refresh.True }, TestCancellationToken);

        var removed = new List<string>();
        var changed = new List<string>();
        _employeeRepository.DocumentsRemoved.AddSyncHandler((o, args) => removed.AddRange(args.Documents.Select(d => d.Id)));
        _employeeRepository.DocumentsChanged.AddSyncHandler((o, args) => changed.AddRange(args.Documents.Select(d => d.Value.Id)));
        _messageBus.ResetMessagesSent();

        // Act
        await _employeeRepository.RemoveAsync(employees, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(new[] { employees[0].Id, employees[2].Id }.Order(), removed.Order());
        Assert.Equal(new[] { employees[0].Id, employees[2].Id }.Order(), changed.Order());
        Assert.Equal(2, _messageBus.MessagesSent);
        Assert.Equal(0, await _employeeRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveAsync_WithAlreadyDeletedDocument_InvalidatesCache()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache()));
        await _client.DeleteAsync(new Elastic.Clients.Elasticsearch.DeleteRequest(_configuration.Employees.Name, employee.Id) { Refresh = Elastic.Clients.Elasticsearch.Refresh.True }, TestCancellationToken);
        Assert.NotNull(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache()));

        // Act
        await _employeeRepository.RemoveAsync(employee, o => o.ImmediateConsistency());

        // Assert
        Assert.Null(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache()));
    }

    private async Task<(EmployeeRepository Repository, MyAppElasticConfiguration Configuration)> CreateRepositoryWithoutIndexAsync()
    {
        await _configuration.DeleteIndexesAsync();
        var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        return (new EmployeeRepository(configuration), configuration);
    }

    private async Task<bool> EmployeesIndexExistsAsync()
    {
        var response = await _client.Indices.ExistsAsync(_configuration.Employees.Name, cancellationToken: TestCancellationToken);
        return response.Exists;
    }

    [Fact]
    public async Task RemoveAsync_WithVersionedDocumentWithoutVersion_DoesNotCreateIndex()
    {
        // Arrange
        var (repository, configuration) = await CreateRepositoryWithoutIndexAsync();
        using var _ = configuration;
        var employee = EmployeeGenerator.Generate(id: ObjectId.GenerateNewId().ToString());

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => repository.RemoveAsync(employee));

        // Assert
        Assert.False(await EmployeesIndexExistsAsync());
    }

    [Fact]
    public async Task RemoveAsync_WithCacheKey_DoesNotCreateIndex()
    {
        // Arrange
        var (repository, configuration) = await CreateRepositoryWithoutIndexAsync();
        using var _ = configuration;
        var employee = EmployeeGenerator.Generate(id: ObjectId.GenerateNewId().ToString());

        // Act
        await Assert.ThrowsAsync<ArgumentException>(() => repository.RemoveAsync(employee, o => o.CacheKey("key").SkipVersionCheck()));

        // Assert
        Assert.False(await EmployeesIndexExistsAsync());
    }

    [Fact]
    public async Task RemoveAsync_WhenRemovingHandlerThrows_DoesNotCreateIndex()
    {
        // Arrange
        var (repository, configuration) = await CreateRepositoryWithoutIndexAsync();
        using var _ = configuration;
        repository.DocumentsRemoving.AddSyncHandler((o, args) => throw new InvalidOperationException("vetoed"));
        var employee = EmployeeGenerator.Generate(id: ObjectId.GenerateNewId().ToString());

        // Act
        await Assert.ThrowsAsync<InvalidOperationException>(() => repository.RemoveAsync(employee, o => o.SkipVersionCheck()));

        // Assert
        Assert.False(await EmployeesIndexExistsAsync());
    }

    [Fact]
    public async Task PatchAsync_WithInvalidExpectedVersion_DoesNotCreateIndex()
    {
        // Arrange
        var (repository, configuration) = await CreateRepositoryWithoutIndexAsync();
        using var _ = configuration;
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new PartialPatch(new { companyName = "Patched" });

        // Act
        await Assert.ThrowsAsync<ArgumentException>(() => repository.PatchAsync(id, patch, o => o.IfVersion("not-a-version")));
        await Assert.ThrowsAsync<ArgumentException>(() => repository.PatchAsync(id, patch, o => o.IfVersion("1:1").SkipVersionCheck()));
        await Assert.ThrowsAsync<ArgumentException>(() => repository.PatchAllAsync(q => q, patch, o => o.IfVersion("1:1")));

        // Assert
        Assert.False(await EmployeesIndexExistsAsync());
    }

    private const string IndexNotFoundResponse = """{"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [employees]","resource.type":"index_or_alias","resource.id":"employees","index_uuid":"_na_","index":"employees"}],"type":"index_not_found_exception","reason":"no such index [employees]","resource.type":"index_or_alias","resource.id":"employees","index_uuid":"_na_","index":"employees"},"status":404}""";

    [Fact]
    public async Task SaveAsync_WithMissingIndex_ThrowsClearErrorInsteadOfVersionConflict()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.RespondNext(1, 404, IndexNotFoundResponse, HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act
        employee.Name = "not saved";
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.SaveAsync(employee, o => o.Cache(false)));

        // Assert
        Assert.IsNotType<VersionConflictDocumentException>(exception);
        Assert.IsNotType<DocumentNotFoundException>(exception);
        Assert.Contains("does not exist", exception.Message);
        Assert.Contains(employee.Id, exception.Message);
    }

    [Fact]
    public async Task SaveAsync_WithMissingIndexInBulk_ThrowsClearErrorInsteadOfVersionConflict()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailFirstItemOfNextBulk(404, "index_not_found_exception", "no such index [employees]");

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => repository.SaveAsync(employees, o => o.Cache(false)));

        // Assert
        Assert.IsNotType<VersionConflictDocumentException>(exception);
        Assert.Contains("does not exist", exception.Message);
        Assert.Contains("1 failed, 1 succeeded", exception.Message);
    }

    [Fact]
    public async Task SaveAsync_WithDocumentDeletedSinceItWasRead_ThrowsVersionConflict()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _client.DeleteAsync(new Elastic.Clients.Elasticsearch.DeleteRequest(_configuration.Employees.Name, employee.Id) { Refresh = Elastic.Clients.Elasticsearch.Refresh.True }, TestCancellationToken);

        // Act & Assert
        employee.Name = "not saved";
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _employeeRepository.SaveAsync(employee, o => o.Cache(false)));
    }

    private sealed class NoCacheEmployeeRepository : EmployeeRepository
    {
        public NoCacheEmployeeRepository(MyAppElasticConfiguration configuration) : base(configuration.Employees)
        {
            DisableCache();
        }
    }

    /// <summary>No change handlers and no cache, so RemoveAllAsync uses delete-by-query.</summary>
    private sealed class PlainEmployeeRepository : ElasticRepositoryBase<Employee>
    {
        public PlainEmployeeRepository(MyAppElasticConfiguration configuration) : base(configuration.Employees)
        {
            DisableCache();
        }
    }

    private const string DeleteByQueryWithConflicts = """{"took":1,"timed_out":false,"total":5,"deleted":3,"batches":1,"version_conflicts":2,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,"requests_per_second":-1.0,"throttled_until_millis":0,"failures":[]}""";

    [Fact]
    public async Task PatchAsyncIds_ScriptPatchWithPipelineWhenRepositoryDisposedDuringRequest_NotifiesAttemptedDocumentsAndThrowsCancelled()
    {
        // Arrange
        const string pipelineId = "write-failure-tests-dispose-pipeline";
        var pipeline = await _client.Ingest.PutPipelineAsync(pipelineId, p => p.Processors(pr => pr.Lowercase(l => l.Field("name"))), TestCancellationToken);
        Assert.True(pipeline.IsValidResponse);
        try
        {
            var invoker = new FaultInjectingRequestInvoker(new HttpRequestInvoker());
            using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { RequestInvoker = invoker };
            var repository = new EmployeeWithPipelineRepository(configuration.Employees, pipelineId);
            var employees = EmployeeGenerator.GenerateEmployees(3, companyId: "1", companyName: "Original");
            await repository.AddAsync(employees, o => o.ImmediateConsistency());
            invoker.BeforeNthRequest(2, HttpMethod.POST, "_update_by_query", () =>
            {
                repository.Dispose();
                return Task.CompletedTask;
            });
            var updatedIds = new List<string>();
            _messageBus.ResetMessagesSent();
            var receivedIds = new System.Collections.Concurrent.ConcurrentBag<string>();
            var notifications = new AsyncCountdownEvent(2);
            await _messageBus.SubscribeAsync<EntityChanged>((message, _) =>
            {
                Assert.Equal(nameof(Employee), message.Type);
                Assert.Equal(ChangeType.Saved, message.ChangeType);
                receivedIds.Add(Assert.IsType<string>(message.Id));
                notifications.Signal();
                return Task.CompletedTask;
            }, TestCancellationToken);

            // Act
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => repository.PatchAsync(employees.Select(e => e.Id).ToArray(), new ScriptPatch("ctx._source.companyName = 'Patched';"), o => o.ImmediateConsistency().UpdateCallback(updatedIds.AddRange)));

            // Assert
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await notifications.WaitAsync(cancellation.Token);
            Assert.Equal([employees[0].Id], updatedIds);
            Assert.Equal(2, invoker.CountRequests(HttpMethod.POST, "_update_by_query"));
            Assert.Equal(2, _messageBus.MessagesSent);
            Assert.Equal(employees.Take(2).Select(employee => employee.Id).Order(), receivedIds.Order());

            // Cancellation inside the native attempt cannot prove to the repository whether that write was sent.
            // The second notification is a refresh hint; this fixture cancels before its HTTP dispatch.
            foreach (var employee in employees)
            {
                var stored = await _employeeRepository.GetByIdAsync(employee.Id, options => options.Cache(false));
                Assert.NotNull(stored);
                Assert.Equal(employee.Id == employees[0].Id ? "Patched" : "Original", stored.CompanyName);
            }
        }
        finally
        {
            await _client.Ingest.DeletePipelineAsync(pipelineId, cancellationToken: TestCancellationToken);
        }
    }

    [Fact]
    public async Task PatchAsyncIds_WhenMultiIndexReadExceedsResultWindow_PatchesEveryDocument()
    {
        // Arrange
        var index = _configuration.MonthlyEmployees;
        var repository = new EmployeeRepository(index);
        var employees = EmployeeGenerator.GenerateEmployees(1100, companyId: "paged-patch");
        await repository.AddAsync(employees, o => o.ImmediateConsistency());
        var settings = await _client.Indices.PutSettingsAsync(index.Name,
            s => s.Settings(i => i.MaxResultWindow(1100)), TestCancellationToken);
        Assert.True(settings.IsValidResponse);
        var updatedIds = new List<string>();

        // Act
        long patched = await repository.PatchAsync(employees.Select(e => e.Id).ToArray(),
            new ActionPatch<Employee>(e => e.CompanyName = "Patched"),
            o => o.ImmediateConsistency().UpdateCallback(updatedIds.AddRange));

        // Assert
        Assert.Equal(employees.Count, patched);
        Assert.Equal(employees.Select(e => e.Id).Order(), updatedIds.Order());
        var stored = await repository.FindAsync(q => q.Company("paged-patch"), o => o.PageLimit(1100).SnapshotPaging());
        Assert.Equal(employees.Count, stored.Documents.Count);
        Assert.All(stored.Documents, e => Assert.Equal("Patched", e.CompanyName));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task PatchAsyncIds_WithCustomTimeSeriesIds_PatchesEachDocumentOnce(bool monthly, bool jsonPatch)
    {
        // Arrange
        IIndex index = monthly ? _configuration.MonthlyEmployees : new DailyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();
        try
        {
            var repository = new EmployeeRepository(index);
            var employees = new[]
            {
                EmployeeGenerator.Generate(id: "first-custom-id", createdUtc: DateTime.UtcNow),
                EmployeeGenerator.Generate(id: "second-custom-id", createdUtc: DateTime.UtcNow.AddMonths(-1))
            };
            await repository.AddAsync(employees, o => o.ImmediateConsistency());
            IPatchOperation patch = jsonPatch
                ? new JsonPatch(new PatchDocument(new AddOperation { Path = "/companyName", Value = "Patched" }))
                : new ActionPatch<Employee>(e => e.CompanyName = "Patched");

            // Act
            long patched = await repository.PatchAsync(new[] { employees[0].Id, employees[1].Id, employees[0].Id }, patch,
                o => o.ImmediateConsistency());

            // Assert
            Assert.Equal(employees.Length, patched);
            foreach (var employee in employees)
            {
                var stored = await _client.GetAsync<Employee>(
                    new Elastic.Clients.Elasticsearch.GetRequest(index.GetIndex(employee.CreatedUtc), employee.Id), TestCancellationToken);
                Assert.Equal("Patched", stored.Source?.CompanyName);
            }
        }
        finally
        {
            await index.DeleteAsync();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task SaveAsync_WithSameIdInDifferentLocations_CorrelatesSuccessfulOriginals(bool differentIndexes, bool conflict)
    {
        IIndex index = differentIndexes ? new MonthlyEmployeeIndex(_configuration, 1) : new RoutedEmployeeIndex(_configuration);
        await index.DeleteAsync();
        try
        {
            using var repository = new SaveNotificationEmployeeRepository(index, useRouting: !differentIndexes);
            Employee[] employees;
            if (differentIndexes)
            {
                // An ObjectId determines a time-series document's index before CreatedUtc is considered.
                // Use a caller-assigned id so the same id can belong to both monthly indexes.
                string id = $"shared-employee-{Guid.NewGuid():N}";
                var now = DateTime.UtcNow;
                employees =
                [
                    EmployeeGenerator.Generate(id: id, companyId: "first", createdUtc: now),
                    EmployeeGenerator.Generate(id: id, companyId: "second", createdUtc: now.AddMonths(-1))
                ];
                Assert.NotEqual(index.GetIndex(employees[0]), index.GetIndex(employees[1]));
                await repository.AddAsync(employees, o => o.ImmediateConsistency().Notifications(false));
            }
            else
            {
                employees = await CreateRoutedEmployeesAsync((RoutedEmployeeIndex)index);
            }

            employees[1].IsDeleted = true;
            var initialRequest = new Elastic.Clients.Elasticsearch.IndexRequest<Employee>(employees[1], index.GetIndex(employees[1]), employees[1].Id)
            {
                Refresh = Elastic.Clients.Elasticsearch.Refresh.True
            };
            if (!differentIndexes)
                initialRequest.Routing = employees[1].CompanyId;
            var initial = await _client.IndexAsync(initialRequest, TestCancellationToken);
            Assert.True(initial.IsValidResponse, initial.DebugInformation);

            var originals = new List<Employee>();
            foreach (var employee in employees)
            {
                var getRequest = new Elastic.Clients.Elasticsearch.GetRequest(index.GetIndex(employee), employee.Id);
                if (!differentIndexes)
                    getRequest.Routing = employee.CompanyId;
                var stored = await _client.GetAsync<Employee>(getRequest, TestCancellationToken);
                Assert.True(stored.Found);
                Assert.NotNull(stored.Source);
                stored.Source.Version = stored.GetElasticVersion();
                originals.Add(stored.Source);
            }

            var updates = originals.Select(e => e.DeepClone()).ToArray();
            updates[0].Name = "changed-first";
            updates[0].IsDeleted = true;
            updates[1].Name = "changed-second";
            updates[1].IsDeleted = false;
            if (conflict)
            {
                var concurrentRequest = new Elastic.Clients.Elasticsearch.UpdateRequest<Employee, object>(index.GetIndex(updates[1]), updates[1].Id)
                {
                    Doc = new { name = "concurrent" },
                    Refresh = Elastic.Clients.Elasticsearch.Refresh.True
                };
                if (!differentIndexes)
                    concurrentRequest.Routing = updates[1].CompanyId;
                var concurrent = await _client.UpdateAsync(concurrentRequest, TestCancellationToken);
                Assert.True(concurrent.IsValidResponse, concurrent.DebugInformation);
            }

            var saving = new List<ModifiedDocument<Employee>>();
            var saved = new List<ModifiedDocument<Employee>>();
            var changed = new List<ModifiedDocument<Employee>>();
            repository.DocumentsSaving.AddSyncHandler((_, args) => saving.AddRange(args.Documents));
            repository.DocumentsSaved.AddSyncHandler((_, args) => saved.AddRange(args.Documents));
            repository.DocumentsChanged.AddSyncHandler((_, args) => changed.AddRange(args.Documents));

            if (conflict)
                await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.SaveAsync(updates, o => o.Originals().AddOriginals(originals[0]).AddOriginals(originals[1]).ImmediateConsistency().Retry(0)));
            else
                await repository.SaveAsync(updates, o => o.Originals().AddOriginals(originals[0]).AddOriginals(originals[1]).ImmediateConsistency().Retry(0));

            Assert.Equal(2, saving.Count);
            for (int i = 0; i < updates.Length; i++)
                Assert.Same(originals[i], Assert.Single(saving, item => ReferenceEquals(item.Value, updates[i])).Original);

            int successful = conflict ? 1 : 2;
            Assert.Equal(successful, saved.Count);
            Assert.Equal(successful, changed.Count);
            Assert.Equal(successful, repository.PublishedChanges.Count);
            for (int i = 0; i < successful; i++)
            {
                Assert.Same(originals[i], Assert.Single(saved, item => ReferenceEquals(item.Value, updates[i])).Original);
                Assert.Same(originals[i], Assert.Single(changed, item => ReferenceEquals(item.Value, updates[i])).Original);
                var notification = Assert.Single(repository.PublishedChanges, item => ReferenceEquals(item.Document, updates[i]));
                Assert.Equal(i is 0 ? ChangeType.Removed : ChangeType.Saved, notification.ChangeType);
            }
        }
        finally
        {
            await index.DeleteAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsyncIds_WithCustomNotificationPublisher_UsesVirtualPublisher(bool clientSide)
    {
        // Arrange
        var repository = new NotificationTrackingEmployeeRepository(_configuration);
        var employees = EmployeeGenerator.GenerateEmployees(2);
        await repository.AddAsync(employees, o => o.ImmediateConsistency().Notifications(false));
        _messageBus.ResetMessagesSent();
        IPatchOperation patch = clientSide
            ? new ActionPatch<Employee>(e => e.CompanyName = "Patched")
            : new ScriptPatch("ctx._source.companyName = 'Patched';");

        // Act
        long patched = await repository.PatchAsync(employees.Select(e => e.Id).ToArray(), patch, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(employees.Count, patched);
        Assert.Equal(employees.Select(e => e.Id).Order(), repository.PublishedIds.Order());
        Assert.Equal(clientSide ? employees.Count : 0, repository.PublishedDocuments.Count);
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAsyncIds_WithSameIdAndDifferentRouting_PatchesBothDocumentsOnce(bool clientSide)
    {
        var index = new RoutedEmployeeIndex(_configuration);
        await index.DeleteAsync();
        try
        {
            var employees = await CreateRoutedEmployeesAsync(index);
            using var repository = new RoutedEmployeeRepository(index);
            IPatchOperation patch = clientSide
                ? new ActionPatch<Employee>(e => e.YearsEmployed += 1)
                : new ScriptPatch("ctx._source.yearsEmployed += 1;");
            var first = new Id(employees[0].Id, employees[0].CompanyId);
            var second = new Id(employees[1].Id, employees[1].CompanyId);

            long patched = await repository.PatchAsync(new Ids(first, second, first), patch, o => o.ImmediateConsistency());

            Assert.Equal(2, patched);
            foreach (var employee in employees)
            {
                var stored = await _client.GetAsync<Employee>(new Elastic.Clients.Elasticsearch.GetRequest(index.Name, employee.Id)
                {
                    Routing = employee.CompanyId
                }, TestCancellationToken);
                Assert.True(stored.Found);
                Assert.Equal(1, stored.Source?.YearsEmployed);
            }
        }
        finally
        {
            await index.DeleteAsync();
        }
    }

    [Fact]
    public async Task PatchAsyncIds_WithMixedRouting_PatchesOnlyRequestedRoutedDocuments()
    {
        var index = new RoutedEmployeeIndex(_configuration);
        await index.DeleteAsync();
        try
        {
            var employees = await CreateRoutedEmployeesAsync(index);
            using var repository = new RoutedEmployeeRepository(index);
            var other = EmployeeGenerator.Generate(id: "unrouted", companyId: "other-parent", yearsEmployed: 0);
            await repository.AddAsync(other, o => o.ImmediateConsistency());

            long patched = await repository.PatchAsync(new Ids(new Id(employees[0].Id, employees[0].CompanyId), new Id(other.Id)),
                new ActionPatch<Employee>(e => e.YearsEmployed += 1), o => o.ImmediateConsistency());

            Assert.Equal(2, patched);
            foreach (var employee in employees.Append(other))
            {
                var stored = await _client.GetAsync<Employee>(new Elastic.Clients.Elasticsearch.GetRequest(index.Name, employee.Id)
                {
                    Routing = employee.CompanyId
                }, TestCancellationToken);
                Assert.True(stored.Found);
                Assert.Equal(ReferenceEquals(employee, employees[1]) ? 0 : 1, stored.Source?.YearsEmployed);
            }
        }
        finally
        {
            await index.DeleteAsync();
        }
    }

    private async Task<Employee[]> CreateRoutedEmployeesAsync(RoutedEmployeeIndex index)
    {
        await index.ConfigureAsync();
        var first = EmployeeGenerator.Generate(id: "shared-id", companyId: "parent-0", yearsEmployed: 0);
        var response = await _client.IndexAsync(first, i => i.Index(index.Name).Id(first.Id).Routing(first.CompanyId)
            .OpType(Elastic.Clients.Elasticsearch.OpType.Create).Refresh(Elastic.Clients.Elasticsearch.Refresh.True), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        for (int parent = 1; parent <= 32; parent++)
        {
            var second = EmployeeGenerator.Generate(id: first.Id, companyId: $"parent-{parent}", yearsEmployed: 0);
            response = await _client.IndexAsync(second, i => i.Index(index.Name).Id(second.Id).Routing(second.CompanyId)
                .OpType(Elastic.Clients.Elasticsearch.OpType.Create).Refresh(Elastic.Clients.Elasticsearch.Refresh.True), TestCancellationToken);
            if (response.IsValidResponse)
                return [first, second];

            Assert.Equal(409, response.ApiCallDetails.HttpStatusCode);
        }

        throw new InvalidOperationException("Could not find routing values on separate shards for the regression test.");
    }

    private sealed class RoutedEmployeeIndex(IElasticConfiguration configuration) : Index<Employee>(configuration, "routed-employees")
    {
        public override void ConfigureIndex(Elastic.Clients.Elasticsearch.IndexManagement.CreateIndexRequestDescriptor descriptor)
        {
            base.ConfigureIndex(descriptor.Settings(s => s.NumberOfShards(2).NumberOfReplicas(0)));
        }
    }

    private sealed class RoutedEmployeeRepository : EmployeeRepository
    {
        public RoutedEmployeeRepository(IIndex index) : base(index)
        {
            HasParent = true;
            GetParentIdFunc = employee => employee.CompanyId;
            DisableCache();
        }
    }

    private sealed class SaveNotificationEmployeeRepository : EmployeeRepository
    {
        public SaveNotificationEmployeeRepository(IIndex index, bool useRouting) : base(index)
        {
            HasParent = useRouting;
            if (useRouting)
                GetParentIdFunc = employee => employee.CompanyId;
            DisableCache();
        }

        public List<(ChangeType ChangeType, Employee Document)> PublishedChanges { get; } = [];

        protected override Task PublishChangeTypeMessageAsync(ChangeType changeType, Employee? document, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
        {
            if (document is not null)
                PublishedChanges.Add((changeType, document));

            return Task.CompletedTask;
        }
    }

    private sealed class NotificationTrackingEmployeeRepository(MyAppElasticConfiguration configuration) : EmployeeRepository(configuration)
    {
        public List<string> PublishedIds { get; } = [];
        public List<Employee> PublishedDocuments { get; } = [];

        protected override Task PublishChangeTypeMessageAsync(ChangeType changeType, Employee? document, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
        {
            if (document is not null)
                PublishedDocuments.Add(document);

            return base.PublishChangeTypeMessageAsync(changeType, document, data, delay);
        }

        protected override Task PublishChangeTypeMessageAsync(ChangeType changeType, string? id, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
        {
            if (id is not null)
                PublishedIds.Add(id);

            return Task.CompletedTask;
        }
    }
}
