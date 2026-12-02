using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Utility;
using Foundatio.Repositories.Models;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>
/// Optimistic concurrency, retry budgets and conflict handling across every write operation.
/// </summary>
public sealed class ConcurrencyTests : ElasticRepositoryTestBase
{
    private readonly IEmployeeRepository _employeeRepository;

    public ConcurrencyTests(ITestOutputHelper output) : base(output)
    {
        _employeeRepository = new EmployeeRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    public static TheoryData<string> PatchTypes => new() { "JsonPatch", "ActionPatch", "PartialPatch", "ScriptPatch" };

    private static IPatchOperation CreatePatch(string patchType)
    {
        return patchType switch
        {
            "JsonPatch" => new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "companyName", Value = "Patched" })),
            "ActionPatch" => new ActionPatch<Employee>(e => e.CompanyName = "Patched"),
            "PartialPatch" => new PartialPatch(new { CompanyName = "Patched" }),
            "ScriptPatch" => new ScriptPatch("ctx._source.companyName = 'Patched';"),
            _ => throw new ArgumentOutOfRangeException(nameof(patchType))
        };
    }

    /// <summary>
    /// Keeps incrementing <c>yearsEmployed</c> with version-checked read-modify-write saves until cancelled, so every
    /// increment that is acknowledged must survive. Returns the number of acknowledged increments per id.
    /// </summary>
    private Task<Dictionary<string, int>> StartIncrementingWriterAsync(IReadOnlyList<string> ids, CancellationToken cancellationToken)
    {
        return Task.Run(async () =>
        {
            var acknowledged = ids.ToDictionary(id => id, _ => 0);
            while (!cancellationToken.IsCancellationRequested)
            {
                foreach (string id in ids)
                {
                    if (cancellationToken.IsCancellationRequested)
                        break;

                    var employee = await _employeeRepository.GetByIdAsync(id, o => o.Cache(false));
                    if (employee is null)
                        continue;

                    employee.YearsEmployed++;
                    try
                    {
                        await _employeeRepository.SaveAsync(employee, o => o.Cache(false));
                        acknowledged[id]++;
                    }
                    catch (VersionConflictDocumentException)
                    {
                    }
                }
            }

            return acknowledged;
        }, cancellationToken);
    }

    [Theory]
    [MemberData(nameof(PatchTypes))]
    public async Task PatchAsyncIds_WithConcurrentWriters_LosesNoUpdates(string patchType)
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(10, companyId: "1", yearsEmployed: 0);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var ids = employees.Select(e => e.Id).ToList();

        using var writerCancellation = new CancellationTokenSource();
        var writer = StartIncrementingWriterAsync(ids, writerCancellation.Token);
        await Task.Delay(100, TestCancellationToken);

        // Act
        long patched = await _employeeRepository.PatchAsync(ids.ToArray(), CreatePatch(patchType), o => o.ImmediateConsistency());
        await writerCancellation.CancelAsync();
        var acknowledged = await writer;

        // Assert
        Assert.Equal(10, patched);
        var results = await _employeeRepository.GetByIdsAsync(ids.ToArray(), o => o.Cache(false));
        Assert.All(results, e =>
        {
            Assert.Equal("Patched", e.CompanyName);
            Assert.Equal(acknowledged[e.Id], e.YearsEmployed);
        });
    }

    private (EmployeeRepository Repository, FaultInjectingRequestInvoker Invoker, MyAppElasticConfiguration Configuration) CreateFaultInjectingRepository()
    {
        var invoker = new FaultInjectingRequestInvoker(new HttpRequestInvoker());
        var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { RequestInvoker = invoker };
        return (new EmployeeRepository(configuration), invoker, configuration);
    }

    private Task BumpYearsEmployedAsync(string companyId)
    {
        return _client.UpdateByQueryAsync<Employee>(_configuration.Employees.Name, u => u
            .Query(q => q.Term(t => t.Field("companyId").Value(companyId)))
            .Script(s => s.Source("ctx._source.yearsEmployed += 1;"))
            .Refresh(), TestCancellationToken);
    }

    [Theory]
    [InlineData("JsonPatch")]
    [InlineData("ActionPatch")]
    [InlineData("PartialPatch")]
    [InlineData("ScriptPatch")]
    public async Task PatchAsync_WithStaleIfVersion_ThrowsVersionConflict(string patchType)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        string? staleVersion = employee.Version;
        employee.Name = "changed";
        await _employeeRepository.SaveAsync(employee, o => o.ImmediateConsistency());

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _employeeRepository.PatchAsync(employee.Id, CreatePatch(patchType), o => o.IfVersion(staleVersion)));
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(current);
        Assert.Equal(employee.Version, current.Version);
        Assert.NotEqual("Patched", current.CompanyName);
    }

    [Theory]
    [InlineData("JsonPatch")]
    [InlineData("ActionPatch")]
    [InlineData("PartialPatch")]
    [InlineData("ScriptPatch")]
    public async Task PatchAsync_WithCurrentIfVersion_AppliesPatch(string patchType)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, CreatePatch(patchType), o => o.IfVersion(employee.Version));

        // Assert
        Assert.True(modified);
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(current);
        Assert.Equal("Patched", current.CompanyName);
        Assert.Equal("1:1", current.Version);
    }

    [Fact]
    public Task PatchAsyncIds_WithIfVersion_ThrowsArgumentException()
    {
        return Assert.ThrowsAsync<ArgumentException>(() => _employeeRepository.PatchAsync(new[] { "1", "2" }, CreatePatch("ScriptPatch"), o => o.IfVersion("1:0")));
    }

    [Fact]
    public async Task RemoveAsync_WithStaleDocument_ThrowsVersionConflictAndKeepsDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var stale = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(stale);
        employee.Name = "changed";
        await _employeeRepository.SaveAsync(employee, o => o.ImmediateConsistency());

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _employeeRepository.RemoveAsync(stale, o => o.ImmediateConsistency()));
        Assert.NotNull(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)));

        var other = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _employeeRepository.RemoveAsync(new[] { stale, other }, o => o.ImmediateConsistency()));
        Assert.Null(await _employeeRepository.GetByIdAsync(other.Id, o => o.Cache(false)));
        Assert.NotNull(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)));
    }

    [Fact]
    public async Task RemoveAsync_WithStaleDocumentAndSkipVersionCheck_RemovesDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var stale = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(stale);
        employee.Name = "changed";
        await _employeeRepository.SaveAsync(employee, o => o.ImmediateConsistency());

        // Act
        await _employeeRepository.RemoveAsync(stale, o => o.SkipVersionCheck().ImmediateConsistency());

        // Assert
        Assert.Null(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)));
    }

    [Fact]
    public async Task RemoveAsync_ByIdWithStaleCache_RemovesDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache().ImmediateConsistency());
        await _client.UpdateAsync<Employee, object>(_configuration.Employees.Name, employee.Id, u => u.Doc(new { name = "changed outside the repository" }).Refresh(Elastic.Clients.Elasticsearch.Refresh.True), TestCancellationToken);

        // Act
        await _employeeRepository.RemoveAsync(employee.Id, o => o.ImmediateConsistency());

        // Assert
        Assert.Null(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SaveAsync_WithStaleVersionAndSkipVersionCheck_OverwritesDocument(bool useVersionCheckFalse)
    {
        // Arrange
        var employees = new List<Employee> { EmployeeGenerator.Generate(), EmployeeGenerator.Generate() };
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var stale = (await _employeeRepository.GetByIdsAsync(employees.Select(e => e.Id).ToArray(), o => o.Cache(false))).ToList();
        foreach (var employee in employees)
            employee.Name = "fresh";
        await _employeeRepository.SaveAsync(employees, o => o.ImmediateConsistency());

        // Act
        stale[0].Name = "single";
        await _employeeRepository.SaveAsync(stale[0], o => useVersionCheckFalse ? o.VersionCheck(false) : o.SkipVersionCheck());
        foreach (var employee in stale)
            employee.Name = "bulk";
        await _employeeRepository.SaveAsync(stale, o => (useVersionCheckFalse ? o.VersionCheck(false) : o.SkipVersionCheck()).ImmediateConsistency());

        // Assert
        var results = await _employeeRepository.GetByIdsAsync(employees.Select(e => e.Id).ToArray(), o => o.Cache(false));
        Assert.All(results, e => Assert.Equal("bulk", e.Name));
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => _employeeRepository.SaveAsync(employees[0], o => o.VersionCheck(true)));
    }

    [Fact]
    public async Task SaveAsync_WithoutVersion_CreatesTheDocumentAndConflictsIfItExists()
    {
        // Arrange
        var employee = EmployeeGenerator.Generate(id: ObjectId.GenerateNewId().ToString());
        var duplicate = EmployeeGenerator.Generate(id: employee.Id, name: "duplicate");
        var bulk = new[] { EmployeeGenerator.Generate(id: ObjectId.GenerateNewId().ToString()), EmployeeGenerator.Generate(id: employee.Id, name: "bulk duplicate") };

        // Act
        await _employeeRepository.SaveAsync(employee, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal("1:0", employee.Version);
        await Assert.ThrowsAsync<DuplicateDocumentException>(() => _employeeRepository.SaveAsync(duplicate));
        await Assert.ThrowsAsync<DuplicateDocumentException>(() => _employeeRepository.SaveAsync(bulk, o => o.ImmediateConsistency()));
        Assert.NotNull(bulk[0].Version);
        Assert.Null(bulk[1].Version);
        Assert.NotNull(await _employeeRepository.GetByIdAsync(bulk[0].Id, o => o.Cache(false)));
        Assert.Equal(employee.Name, (await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Name);

        await _employeeRepository.SaveAsync(duplicate, o => o.SkipVersionCheck().ImmediateConsistency());
        Assert.Equal("duplicate", (await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)))?.Name);
    }

    [Fact]
    public async Task RemoveAsync_WithoutVersion_ThrowsUnlessVersionCheckSkipped()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var unversioned = EmployeeGenerator.Generate(id: employee.Id);
        var other = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        // Act & Assert
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _employeeRepository.RemoveAsync(new[] { other, unversioned }));
        Assert.Contains("has no version", exception.Message);
        Assert.NotNull(await _employeeRepository.GetByIdAsync(other.Id, o => o.Cache(false)));

        await _employeeRepository.RemoveAsync(unversioned, o => o.SkipVersionCheck().ImmediateConsistency());
        Assert.Null(await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false)));
    }

    [Theory]
    [InlineData(429)]
    [InlineData(503)]
    public async Task SaveAsync_WithTransientFailures_RetriesAndSucceeds(int statusCode)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(2, statusCode, HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act
        employee.Name = "saved after retries";
        await repository.SaveAsync(employee, o => o.Cache(false));

        // Assert
        Assert.Equal(2, invoker.InjectedCount);
        Assert.Equal(3, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
        Assert.Equal("1:1", employee.Version);
    }

    [Fact]
    public async Task SaveAsync_WithTransientFailureAndRetryZero_FailsFast()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(1, 503, HttpMethod.PUT, $"/_doc/{employee.Id}");

        // Act & Assert
        employee.Name = "not saved";
        var exception = await Assert.ThrowsAnyAsync<DocumentException>(() => repository.SaveAsync(employee, o => o.Cache(false).Retry(0)));
        Assert.IsNotType<VersionConflictDocumentException>(exception);
        Assert.Equal(1, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
    }

    [Fact]
    public async Task SaveAsync_WithVersionConflict_IsNotRetried()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var stale = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(stale);
        await _employeeRepository.SaveAsync(employee, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.SaveAsync(stale, o => o.Cache(false)));
        Assert.Equal(1, invoker.CountRequests(HttpMethod.PUT, $"/_doc/{employee.Id}"));
    }

    [Fact]
    public async Task AddAsync_CollectionWithTransientBulkFailure_RetriesAndAddsAll()
    {
        // Arrange
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(1, 503, HttpMethod.POST, "_bulk");
        var employees = EmployeeGenerator.GenerateEmployees(3);

        // Act
        await repository.AddAsync(employees, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(3, await _employeeRepository.CountAsync(o => o.ImmediateConsistency()));
        Assert.All(employees, e => Assert.NotNull(e.Version));
    }

    [Fact]
    public async Task PatchAsync_ScriptPatchWithTransientFailure_Retries()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.FailNext(1, 429, HttpMethod.POST, $"/_update/{employee.Id}");

        // Act
        bool modified = await repository.PatchAsync(employee.Id, CreatePatch("ScriptPatch"));

        // Assert
        Assert.True(modified);
        Assert.Equal(2, invoker.CountRequests(HttpMethod.POST, $"/_update/{employee.Id}"));
    }

    [Fact]
    public async Task PatchAsync_WithPipelineAndStaleSearchVersion_RefreshesBeforeConflictRetry()
    {
        // Arrange
        const string pipelineId = "concurrency-stale-search-pipeline";
        var pipeline = await _client.Ingest.PutPipelineAsync(pipelineId, p => p.Processors(pr => pr.Lowercase(l => l.Field("name"))), TestCancellationToken);
        Assert.True(pipeline.IsValidResponse, pipeline.DebugInformation);
        try
        {
            var invoker = new FaultInjectingRequestInvoker(new HttpRequestInvoker());
            using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { RequestInvoker = invoker };
            using var repository = new EmployeeWithPipelineRepository(configuration.Employees, pipelineId);
            var settings = await _client.Indices.PutSettingsAsync(configuration.Employees.Name,
                s => s.Settings(i => i.RefreshInterval(Elastic.Clients.Elasticsearch.Duration.MinusOne)), TestCancellationToken);
            Assert.True(settings.IsValidResponse, settings.DebugInformation);
            var employee = await repository.AddAsync(EmployeeGenerator.Generate(name: "ORIGINAL", yearsEmployed: 0), o => o.ImmediateConsistency());
            var concurrentWrite = await _client.UpdateAsync<Employee, object>(configuration.Employees.Name, employee.Id,
                u => u.Doc(new { name = "CONCURRENT", yearsEmployed = 5 }).Refresh(Elastic.Clients.Elasticsearch.Refresh.False), TestCancellationToken);
            Assert.True(concurrentWrite.IsValidResponse, concurrentWrite.DebugInformation);
            var searchable = await _client.SearchAsync<Employee>(s => s.Indices(configuration.Employees.Name)
                .Query(q => q.Ids(i => i.Values(new Elastic.Clients.Elasticsearch.Ids([new Elastic.Clients.Elasticsearch.Id(employee.Id)])))), TestCancellationToken);
            Assert.True(searchable.IsValidResponse, searchable.DebugInformation);
            Assert.Equal(0, Assert.Single(searchable.Documents).YearsEmployed);

            // Act
            bool patched = await repository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.yearsEmployed += 1;"),
                o => o.Consistency(Consistency.Eventual).Retry(1));

            // Assert
            Assert.True(patched);
            Assert.Equal(2, invoker.CountRequests(HttpMethod.POST, "_update_by_query"));
            Assert.Equal(1, invoker.CountRequests(HttpMethod.POST, "_refresh"));
            var current = await _client.GetAsync<Employee>(new Elastic.Clients.Elasticsearch.GetRequest(configuration.Employees.Name, employee.Id), TestCancellationToken);
            Assert.True(current.Found, current.DebugInformation);
            Assert.Equal("concurrent", current.Source?.Name);
            Assert.Equal(6, current.Source?.YearsEmployed);
        }
        finally
        {
            await _configuration.Employees.DeleteAsync();
            await _client.Ingest.DeletePipelineAsync(pipelineId, cancellationToken: TestCancellationToken);
        }
    }

    private sealed class DateHookEmployeeRepository(IIndex index) : EmployeeRepository(index)
    {
        public int DocumentDateCalls { get; private set; }
        public int JsonDateCalls { get; private set; }

        protected override void SetDocumentDates(Employee document, TimeProvider timeProvider)
        {
            DocumentDateCalls++;
            base.SetDocumentDates(document, timeProvider);
        }

        protected override void ApplyDateTracking(JsonNode target)
        {
            JsonDateCalls++;
            base.ApplyDateTracking(target);
        }
    }

    [Fact]
    public async Task PatchAsync_JsonPatchWithConcurrentWritersAndRetryZero_FailsFast()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var (repository, invoker, configuration) = CreateFaultInjectingRepository();
        using var _ = configuration;
        invoker.BeforeNextBulk(async () => await _client.UpdateAsync<Employee, object>(_configuration.Employees.Name, employee.Id, u => u.Doc(new { name = "concurrent" }), TestCancellationToken));

        // Act & Assert
        await Assert.ThrowsAsync<VersionConflictDocumentException>(() => repository.PatchAsync(employee.Id, CreatePatch("JsonPatch"), o => o.Retry(0)));
        Assert.Equal(1, invoker.CountRequests(HttpMethod.POST, "_bulk"));

        // With the default budget the same race is retried and the patch lands on top of the concurrent change.
        invoker.BeforeNextBulk(async () => await _client.UpdateAsync<Employee, object>(_configuration.Employees.Name, employee.Id, u => u.Doc(new { name = "concurrent again" }), TestCancellationToken));
        Assert.True(await repository.PatchAsync(employee.Id, CreatePatch("JsonPatch")));
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(current);
        Assert.Equal("Patched", current.CompanyName);
        Assert.Equal("concurrent again", current.Name);
    }

    private sealed class NoCacheEmployeeRepository : EmployeeRepository
    {
        public NoCacheEmployeeRepository(MyAppElasticConfiguration configuration) : base(configuration.Employees)
        {
            DisableCache();
        }
    }

    /// <summary>
    /// Reindexing doesn't preserve <c>_seq_no</c>/<c>_primary_term</c>, and the version check only compares that pair, so a
    /// version captured before the reindex is rejected only when the new index assigned a different pair. The pair the new
    /// index assigns depends on the reindexer's passes, so this test doesn't assume it: it asserts the guaranteed rule
    /// (conflict if and only if the pairs differ) for documents saved a different number of times before the reindex. When
    /// the pairs match, the stale copy silently overwrites the migrated document, which is why callers must re-read after a
    /// reindex.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task SaveAsync_AfterReindex_WithPreReindexVersion_ConflictsOnlyWhenSequencePairDiffers(int savesBeforeReindex)
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await _configuration.Employees.DeleteAsync();
        await version1Index.DeleteAsync();
        await version2Index.DeleteAsync();
        try
        {
            await version1Index.ConfigureAsync();
            var repository = new EmployeeRepository(version1Index);
            var employee = await repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
            for (int i = 0; i < savesBeforeReindex; i++)
            {
                employee.Name = $"update {i}";
                await repository.SaveAsync(employee, o => o.ImmediateConsistency());
            }

            string? preReindexVersion = employee.Version;
            Assert.Equal($"1:{savesBeforeReindex}", preReindexVersion);
            string? expectedSourceVersion = savesBeforeReindex is 0 ? null : $"1:{savesBeforeReindex - 1}";

            await version2Index.ConfigureAsync();
            await version2Index.ReindexAsync();
            await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

            // Act
            var reindexedRepository = new EmployeeRepository(version2Index);
            var reindexed = await reindexedRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
            Assert.NotNull(reindexed);
            employee.Name = "stale";

            // Assert
            Assert.NotNull(reindexed.Version);
            if (preReindexVersion != reindexed.Version)
            {
                await Assert.ThrowsAsync<VersionConflictDocumentException>(() => reindexedRepository.SaveAsync(employee, o => o.Cache(false)));
            }
            else
            {
                expectedSourceVersion = preReindexVersion;
                await reindexedRepository.SaveAsync(employee, o => o.Cache(false).ImmediateConsistency());
                var overwritten = await reindexedRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
                Assert.Equal("stale", overwritten?.Name);
            }

            var source = await _client.GetAsync<Dictionary<string, object?>>(new Elastic.Clients.Elasticsearch.GetRequest(version2Index.Name, employee.Id), TestCancellationToken);
            Assert.True(source.Found);
            Assert.NotNull(source.Source);
            Assert.True(source.Source.TryGetValue("version", out var sourceVersion));
            Assert.Equal(expectedSourceVersion, sourceVersion);
        }
        finally
        {
            await version1Index.DeleteAsync();
            await version2Index.DeleteAsync();
        }
    }

    [Fact]
    public async Task PatchAllAsync_ScriptPatchWithCacheWhenScriptFailsForOneDocument_PatchesTheRestAndThrows()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(12, companyId: "1");
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        string failId = employees[3].Id;
        var script = new ScriptPatch("if (ctx._id == params.failId) { throw new IllegalArgumentException('boom'); } ctx._source.companyName = 'Patched';")
        {
            Params = new Dictionary<string, object> { ["failId"] = failId }
        };
        var updatedIds = new List<string>();

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() =>
            _employeeRepository.PatchAllAsync(q => q.Company("1"), script, o => o.PageLimit(5).ImmediateConsistency().UpdateCallback(updatedIds.AddRange)));

        // Assert
        Assert.Contains(failId, exception.Message);
        Assert.Equal(11, updatedIds.Count);
        var results = await _employeeRepository.GetByIdsAsync(employees.Select(e => e.Id).ToArray(), o => o.Cache(false));
        Assert.All(results, e => Assert.Equal(e.Id == failId ? employees[3].CompanyName : "Patched", e.CompanyName));
    }
}
