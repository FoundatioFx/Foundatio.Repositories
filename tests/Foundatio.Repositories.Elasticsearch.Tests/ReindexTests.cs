using System;
using System.Collections.Generic;
using System.Collections.Specialized;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Fluent;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Transport;
using Foundatio.AsyncEx;
using Foundatio.Lock;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ReindexTests : ElasticRepositoryTestBase
{
    public ReindexTests(ITestOutputHelper output) : base(output)
    {
        Log.SetLogLevel<EmployeeRepository>(LogLevel.Warning);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync(false);
    }

    [Fact]
    public async Task CanReindexSameIndexAsync()
    {
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository repository = new EmployeeRepository(_configuration);
        var employee = await repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        // ES does not support reindexing into the same index -- verify data is preserved after the failed reindex attempt
        var newIndex = new EmployeeIndexWithYearsEmployed(_configuration);
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => newIndex.ReindexAsync());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        var result = await repository.GetByIdAsync(employee.Id);
        Assert.NotNull(result);
        Assert.Equal(employee.Id, result.Id);
    }

    [Fact]
    public async Task CanResumeReindexAsync()
    {
        const int numberOfEmployeesToCreate = 2000;

        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        await version1Repository.AddAsync(EmployeeGenerator.GenerateEmployees(numberOfEmployeesToCreate), o => o.ImmediateConsistency());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(numberOfEmployeesToCreate, countResponse.Count);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        // Throw error before second repass.
        await Assert.ThrowsAsync<ApplicationException>(async () => await version2Index.ReindexAsync((progress, message) =>
        {
            _logger.LogInformation("Reindex Progress {0}%: {1}", progress, message);
            if (progress == 91)
                throw new ApplicationException("Random Error");

            return Task.CompletedTask;
        }));

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        // Add a document and ensure it resumes from this document.
        await version1Repository.AddAsync(EmployeeGenerator.Generate(ObjectId.GenerateNewId(DateTime.UtcNow.AddMinutes(1)).ToString()), o => o.ImmediateConsistency());
        await version2Index.ReindexAsync();

        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(numberOfEmployeesToCreate + 1, countResponse.Count);

        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task CanHandleReindexFailureAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        await version1Repository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        //Create invalid mappings
        var response = await _client.Indices.CreateAsync(version2Index.VersionedName, d => d.Mappings<Employee>(map => map
            .Dynamic(DynamicMapping.False)
            .Properties(p => p
                .IntegerNumber(e => e.Id)
            )), cancellationToken: TestCancellationToken);
        _logger.LogRequest(response);

        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await Assert.ThrowsAsync<ReindexIncompleteException>(() => version2Index.ReindexAsync());
        await version2Index.Configuration.Client.Indices.RefreshAsync(Indices.All, cancellationToken: TestCancellationToken);

        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.True(indices.ContainsKey(version1Index.VersionedName));

        // Verify indices exist
        var index1Exists = await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken);
        Assert.True(index1Exists.Exists);
        var index2Exists = await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken);
        Assert.True(index2Exists.Exists);
        var errorIndexExists = await _client.Indices.ExistsAsync($"{version2Index.VersionedName}-error", cancellationToken: TestCancellationToken);
        Assert.True(errorIndexExists.Exists);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(0, countResponse.Count);

        countResponse = await _client.CountAsync<object>(d => d.Indices($"{version2Index.VersionedName}-error"), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);
    }

    [Fact]
    public async Task CanReindexVersionedIndexAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        var indexes = _client.GetIndicesPointingToAlias(version1Index.Name);
        Assert.Single(indexes);

        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasResponse);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        // Make sure we can write to the index still. Should go to the old index until after the reindex is complete.
        IEmployeeRepository version2Repository = new EmployeeRepository(_configuration);
        await version2Repository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(2, countResponse.Count);

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(0, countResponse.Count);

        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // alias should still point to the old version until reindex
        aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);

        await version2Index.ReindexAsync();

        aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(2, countResponse.Count);

        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        employee = await version2Repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(3, countResponse.Count);
    }

    [Fact]
    public async Task CanReindexVersionedIndexWithCorrectMappingsAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        await version2Index.ReindexAsync();

        var existsResponse = await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var mappingResponse = await _client.Indices.GetMappingAsync<Employee>(m => m.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(mappingResponse);
        Assert.True(mappingResponse.IsValidResponse);
        var mappingsV1 = mappingResponse.Mappings[version1Index.VersionedName];
        Assert.NotNull(mappingsV1);

        existsResponse = await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);
        string version1Mappings = ToJson(mappingsV1);

        mappingResponse = await _client.Indices.GetMappingAsync<Employee>(m => m.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(mappingResponse);
        Assert.True(mappingResponse.IsValidResponse);
        var mappingsV2 = mappingResponse.Mappings[version2Index.VersionedName];
        Assert.NotNull(mappingsV2);
        string version2Mappings = ToJson(mappingsV2);
        Assert.Equal(version1Mappings, version2Mappings);
    }

    [Fact]
    public async Task CanReindexVersionedIndexWithReindexScriptAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version20Index = new VersionedEmployeeIndex(_configuration, 20) { DiscardIndexesOnReindex = false };
        await version20Index.DeleteAsync();

        var version21Index = new VersionedEmployeeIndex(_configuration, 21) { DiscardIndexesOnReindex = false };
        await version21Index.DeleteAsync();

        await using (new AsyncDisposableAction(() => version1Index.DeleteAsync()))
        {
            await version1Index.ConfigureAsync();
            IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

            var utcNow = DateTime.UtcNow;
            var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            await using AsyncDisposableAction version20Scope = new(() => version20Index.DeleteAsync());
            await version20Index.ConfigureAsync();
            await version20Index.ReindexAsync();

            IEmployeeRepository version20Repository = new EmployeeRepository(version20Index);
            var result = await version20Repository.GetByIdAsync(employee.Id);
            Assert.NotNull(result);
            Assert.Equal("scripted", result.CompanyName);

            await using AsyncDisposableAction version21Scope = new(() => version21Index.DeleteAsync());
            await version21Index.ConfigureAsync();
            await version21Index.ReindexAsync();

            IEmployeeRepository version21Repository = new EmployeeRepository(version21Index);
            result = await version21Repository.GetByIdAsync(employee.Id);
            Assert.NotNull(result);
            Assert.Equal("typed script", result.CompanyName);
        }

        await using (new AsyncDisposableAction(() => version1Index.DeleteAsync()))
        {
            await version1Index.ConfigureAsync();
            IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

            var utcNow = DateTime.UtcNow;
            var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            await using AsyncDisposableAction version21Scope = new(() => version21Index.DeleteAsync());
            await version21Index.ConfigureAsync();
            await version21Index.ReindexAsync();

            IEmployeeRepository version21Repository = new EmployeeRepository(version21Index);
            var result = await version21Repository.GetByIdAsync(employee.Id);
            Assert.NotNull(result);
            Assert.Equal("typed script", result.CompanyName);
        }
    }

    [Fact]
    public async Task HandleFailureInReindexScriptAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version22Index = new VersionedEmployeeIndex(_configuration, 22) { DiscardIndexesOnReindex = false };
        await version22Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version22Scope = new(() => version22Index.DeleteAsync());
        await version22Index.ConfigureAsync();
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => version22Index.ReindexAsync());

        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);
    }

    [Fact]
    public async Task CanReindexVersionedIndexWithDataInBothIndexesAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        // swap the alias so we write to v1 and v2 and try to reindex.
        await _client.Indices.UpdateAliasesAsync(x => x.Actions(
            a => a.Remove(r => r.Alias(version1Index.Name).Index(version1Index.VersionedName)),
            a => a.Add(ad => ad.Alias(version2Index.Name).Index(version2Index.VersionedName))), cancellationToken: TestCancellationToken);

        IEmployeeRepository version2Repository = new EmployeeRepository(_configuration);
        await version2Repository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(1, countResponse.Count);

        // swap back the alias
        await _client.Indices.UpdateAliasesAsync(x => x.Actions(
            a => a.Remove(r => r.Alias(version2Index.Name).Index(version2Index.VersionedName)),
            a => a.Add(ad => ad.Alias(version1Index.Name).Index(version1Index.VersionedName))), cancellationToken: TestCancellationToken);

        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // alias should still point to the old version until reindex
        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);

        await version2Index.ReindexAsync();

        aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        await _client.Indices.RefreshAsync(Indices.All, cancellationToken: TestCancellationToken);
        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(2, countResponse.Count);

        // The old index is kept because the new one holds a document that was not copied from it.
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task CanReindexVersionedIndexWithUpdatedDocsAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository repository = new EmployeeRepository(_configuration);
        var employee = await repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // alias should still point to the old version until reindex
        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasResponse);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);

        var countdown = new AsyncCountdownEvent(1);
        var reindexTask = version2Index.ReindexAsync(async (progress, message) =>
        {
            _logger.LogInformation("Reindex Progress {Progress}%: {Message}", progress, message);
            // Signal after any progress is made (reindex has started processing)
            if (progress > 0 && countdown.CurrentCount > 0)
            {
                countdown.Signal();
                await Task.Delay(1000, TestCancellationToken);
            }
        });

        // Wait until the first reindex pass is done (with timeout to prevent hang).
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await countdown.WaitAsync(cts.Token);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow));
        employee.Name = "Updated";
        await repository.SaveAsync(employee);

        // Resume after everythings been indexed.
        await reindexTask;
        aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        await _client.Indices.RefreshAsync(Indices.All, cancellationToken: TestCancellationToken);
        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(2, countResponse.Count);

        var result = await repository.GetByIdAsync(employee.Id);
        Assert.NotNull(result);
        employee.Version = result.Version; // SeqNo/PrimaryTerm is not preserved across reindex
        Assert.Equal(ToJson(employee), ToJson(result));
        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task CanReindexVersionedIndexWithDeletedDocsAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository repository = new EmployeeRepository(_configuration);
        var employee = await repository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // alias should still point to the old version until reindex
        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasResponse);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version1Index.VersionedName, indices.First().Key);

        var countdown = new AsyncCountdownEvent(1);
        var reindexTask = version2Index.ReindexAsync(async (progress, message) =>
        {
            _logger.LogInformation("Reindex Progress {Progress}%: {Message}", progress, message);
            // Signal after any progress is made (reindex has started processing)
            if (progress > 0 && countdown.CurrentCount > 0)
            {
                countdown.Signal();
                await Task.Delay(1000, TestCancellationToken);
            }
        });

        // Wait until the first reindex pass is done (with timeout to prevent hang).
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await countdown.WaitAsync(cts.Token);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        await repository.RemoveAllAsync(o => o.ImmediateConsistency());

        // Resume after everythings been indexed.
        await reindexTask;
        aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasResponse);
        Assert.True(aliasResponse.IsValidResponse, aliasResponse.GetErrorMessage());
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        // The deleted document is still in the new index, so the old index is kept to show what was deleted.
        Assert.True(countResponse.IsValidResponse, countResponse.GetErrorMessage());
        Assert.Equal(0, countResponse.Count);
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains("documents that were deleted from it may still be in the new index"));

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse, countResponse.GetErrorMessage());
        Assert.Equal(1, countResponse.Count);

        var reindexedEmployee = await repository.GetByIdAsync(employee.Id);
        Assert.NotNull(reindexedEmployee);
        employee.Version = reindexedEmployee.Version; // SeqNo/PrimaryTerm is not preserved across reindex
        Assert.Equal(employee, reindexedEmployee);
    }

    [Fact]
    public async Task CanReindexTimeSeriesIndexAsync()
    {
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        var aliasCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasCountResponse);
        Assert.True(aliasCountResponse.IsValidResponse);
        Assert.Equal(1, aliasCountResponse.Count);

        var indexCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.GetIndex(utcNow)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(indexCountResponse);
        Assert.True(indexCountResponse.IsValidResponse);
        Assert.Equal(1, indexCountResponse.Count);

        indexCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.GetVersionedIndex(utcNow, 1)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(indexCountResponse);
        Assert.True(indexCountResponse.IsValidResponse);
        Assert.Equal(1, indexCountResponse.Count);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        IEmployeeRepository version2Repository = new EmployeeRepository(version2Index);

        // Make sure we write to the old index.
        await version2Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());

        aliasCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasCountResponse);
        Assert.True(aliasCountResponse.IsValidResponse);
        Assert.Equal(2, aliasCountResponse.Count);

        indexCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.GetVersionedIndex(utcNow, 1)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(indexCountResponse);
        Assert.True(indexCountResponse.IsValidResponse);
        Assert.Equal(2, indexCountResponse.Count);

        var existsResponse = await _client.Indices.ExistsAsync(version2Index.GetVersionedIndex(utcNow, 2), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);

        // alias should still point to the old version until reindex
        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var aliasIndices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var aliasIndices = aliasesResponse.Values;
#endif
        Assert.Equal(version1Index.GetVersionedIndex(employee.CreatedUtc, 1), aliasIndices.Single().Key);

        var aliases = aliasIndices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(version1Index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        await version2Index.ReindexAsync();

        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse, aliasesResponse.GetErrorMessage());
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        aliasIndices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        aliasIndices = aliasesResponse.Values;
#endif
        Assert.Equal(version1Index.GetVersionedIndex(employee.CreatedUtc, 2), aliasIndices.Single().Key);

        aliases = aliasIndices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(version1Index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        existsResponse = await _client.Indices.ExistsAsync(version1Index.GetVersionedIndex(utcNow, 1), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);

        existsResponse = await _client.Indices.ExistsAsync(version2Index.GetVersionedIndex(utcNow, 2), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);
    }

    [Fact]
    public async Task ReindexAsync_DailyIndexWithReindexScript_ExecutesScript()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndexWithReindexScripts(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndexWithReindexScripts(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);
        Assert.NotEqual("daily-scripted", employee.CompanyName);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        // Act
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        IEmployeeRepository version2Repository = new EmployeeRepository(version2Index);
        var result = await version2Repository.GetByIdAsync(employee.Id);
        Assert.NotNull(result);
        Assert.Equal("daily-scripted", result.CompanyName);
    }

    [Fact]
    public async Task CanReindexTimeSeriesIndexWithCorrectMappingsAsync()
    {
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        await version2Index.ReindexAsync();

        var existsResponse = await _client.Indices.ExistsAsync(version1Index.GetVersionedIndex(utcNow, 1), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        string indexV1 = version1Index.GetVersionedIndex(utcNow, 1);
        var mappingResponse = await _client.Indices.GetMappingAsync<Employee>(m => m.Indices(indexV1), cancellationToken: TestCancellationToken);
        _logger.LogRequest(mappingResponse);
        Assert.True(mappingResponse.IsValidResponse);
        var mappingsV1 = mappingResponse.Mappings[indexV1];
        Assert.NotNull(mappingsV1);
        string version1Mappings = ToJson(mappingsV1);

        string indexV2 = version2Index.GetVersionedIndex(utcNow, 2);
        existsResponse = await _client.Indices.ExistsAsync(indexV2, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        mappingResponse = await _client.Indices.GetMappingAsync<Employee>(m => m.Indices(indexV2), cancellationToken: TestCancellationToken);
        _logger.LogRequest(mappingResponse);
        Assert.True(mappingResponse.IsValidResponse);
        var mappingsV2 = mappingResponse.Mappings[indexV2];
        Assert.NotNull(mappingsV2);
        string version2Mappings = ToJson(mappingsV2);
        Assert.Equal(version1Mappings, version2Mappings);
    }

    [Fact]
    public async Task CanReindexTimeSeriesIndexWithReindexScriptAsync()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndexWithReindexScript(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndexWithReindexScript(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        IEmployeeRepository version2Repository = new EmployeeRepository(version2Index);
        var result = await version2Repository.GetByIdAsync(employee.Id);
        Assert.NotNull(result);
        Assert.Equal("daily-reindex-script", result.CompanyName);
    }

    [Fact]
    public async Task RenameFieldScript_WithTopLevelField_RenamesFieldDuringReindex()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndexWithFieldRename(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndexWithFieldRename(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var employee = await version1Repository.AddAsync(
            EmployeeGenerator.Generate(companyName: "TestCompany", createdUtc: DateTime.UtcNow),
            o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        var request = new GetRequest(version2Index.VersionedName, employee.Id);
        var response = await _client.GetAsync<Dictionary<string, object>>(request, cancellationToken: TestCancellationToken);
        Assert.True(response.IsValidResponse);
        Assert.NotNull(response.Source);
        Assert.True(response.Source.TryGetValue("companyNameRenamed", out var companyNameRenamed));
        Assert.Equal("TestCompany", companyNameRenamed?.ToString());
        Assert.False(response.Source.ContainsKey("companyName"));
    }

    [Fact]
    public async Task RenameFieldScript_WithNestedField_RenamesNestedFieldDuringReindex()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndexWithNestedFieldRename(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndexWithNestedFieldRename(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var employee = EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow);
        employee.Data["oldField"] = "nestedValue";
        employee = await version1Repository.AddAsync(employee, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        var request = new GetRequest(version2Index.VersionedName, employee.Id);
        var response = await _client.GetAsync<Dictionary<string, object>>(request, cancellationToken: TestCancellationToken);
        Assert.True(response.IsValidResponse);
        Assert.NotNull(response.Source);
        Assert.True(response.Source.TryGetValue("data", out var data));

        string json = ToJson(data);
        Assert.Equal("{\"newField\":\"nestedValue\"}", json);
    }

    [Fact]
    public async Task RemoveFieldScript_WithTopLevelField_RemovesFieldDuringReindex()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndexWithFieldRemove(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndexWithFieldRemove(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var employee = await version1Repository.AddAsync(
            EmployeeGenerator.Generate(companyName: "TestCompany", createdUtc: DateTime.UtcNow),
            o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        var request = new GetRequest(version2Index.VersionedName, employee.Id);
        var response = await _client.GetAsync<Dictionary<string, object>>(request, cancellationToken: TestCancellationToken);
        Assert.True(response.IsValidResponse);
        Assert.NotNull(response.Source);
        Assert.False(response.Source.ContainsKey("companyName"));
    }

    [Fact]
    public async Task RemoveFieldScript_WithNestedField_RemovesNestedFieldDuringReindex()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndexWithNestedFieldRemove(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndexWithNestedFieldRemove(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var employee = EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow);
        employee.Data["oldField"] = "nestedValue";
        employee.Data["keepField"] = "keepValue";
        employee = await version1Repository.AddAsync(employee, o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        var request = new GetRequest(version2Index.VersionedName, employee.Id);
        var response = await _client.GetAsync<Dictionary<string, object>>(request, cancellationToken: TestCancellationToken);
        Assert.True(response.IsValidResponse);
        Assert.NotNull(response.Source);
        Assert.True(response.Source.TryGetValue("data", out var data));

        string json = ToJson(data);
        Assert.Equal("{\"keepField\":\"keepValue\"}", json);
    }

    [Fact]
    public async Task ReindexAsync_ConcurrentCalls_OnlyOneCompletes()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await version1Index.ConfigureAsync();
        IEmployeeRepository repo = new EmployeeRepository(_configuration);
        await repo.AddAsync(EmployeeGenerator.GenerateEmployees(100), o => o.ImmediateConsistency());

        await version2Index.ConfigureAsync();

        // Act
        var task1 = version2Index.ReindexAsync();
        var task2 = version2Index.ReindexAsync();
        await Task.WhenAll(task1, task2);

        // Assert
        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasResponse.Aliases);
        var indices = aliasResponse.Aliases;
#else
        Assert.NotNull(aliasResponse.Values);
        var indices = aliasResponse.Values;
#endif
        Assert.Single(indices);
        Assert.Equal(version2Index.VersionedName, indices.First().Key);

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(100, countResponse.Count);

        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_LockPreventsHandlerAndDirectConcurrency()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await version1Index.ConfigureAsync();
        IEmployeeRepository repo = new EmployeeRepository(_configuration);
        await repo.AddAsync(EmployeeGenerator.GenerateEmployees(100), o => o.ImmediateConsistency());
        await version2Index.ConfigureAsync();

        string lockKey = ElasticReindexer.GetLockName(version2Index.Name);
        await using var externalLock = await _configuration.LockProvider.AcquireAsync(lockKey, TimeSpan.FromMinutes(1), TestCancellationToken);
        Assert.NotNull(externalLock);

        // Act - Start reindex on a background thread and verify it blocks
        var reindexStarted = new TaskCompletionSource<bool>();
        var reindexTask = Task.Run(async () =>
        {
            reindexStarted.SetResult(true);
            await version2Index.ReindexAsync();
        }, TestCancellationToken);
        await reindexStarted.Task;
        await Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert - Lock prevented reindex from completing
        Assert.False(reindexTask.IsCompleted);

        // Cleanup - Release lock and wait for reindex to complete, then delete
        await externalLock.ReleaseAsync();
        await reindexTask;
        await version2Index.DeleteAsync();
    }

    [Fact]
    public async Task ReindexAsync_AliasLockBlocksSubsequentVersionTransition()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();
        var version3Index = new VersionedEmployeeIndex(_configuration, 3);
        await version3Index.DeleteAsync();

        await version1Index.ConfigureAsync();
        IEmployeeRepository repo = new EmployeeRepository(_configuration);
        await repo.AddAsync(EmployeeGenerator.GenerateEmployees(100), o => o.ImmediateConsistency());
        await version2Index.ConfigureAsync();
        await version3Index.ConfigureAsync();

        string lockKey = ElasticReindexer.GetLockName(version1Index.Name);
        await using var reindexLock = await _configuration.LockProvider.AcquireAsync(lockKey, TimeSpan.FromMinutes(1), TestCancellationToken);
        Assert.NotNull(reindexLock);

        // Act - Start reindex on a background thread and verify it blocks
        var reindexStarted = new TaskCompletionSource<bool>();
        var reindexTask = Task.Run(async () =>
        {
            reindexStarted.SetResult(true);
            await version3Index.ReindexAsync();
        }, TestCancellationToken);
        await reindexStarted.Task;
        await Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert - Lock prevented reindex from completing; data unchanged
        Assert.False(reindexTask.IsCompleted);
        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.VersionedName), cancellationToken: TestCancellationToken);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(100, countResponse.Count);

        // Cleanup - Release lock and wait for reindex to complete, then delete
        await reindexLock.ReleaseAsync();
        await reindexTask;
        await version3Index.DeleteAsync();
    }

    [Fact]
    public async Task ReindexAsync_WhenCancelled_DoesNotCompleteReindex()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await version1Index.ConfigureAsync();
        IEmployeeRepository repo = new EmployeeRepository(_configuration);
        await repo.AddAsync(EmployeeGenerator.GenerateEmployees(5000), o => o.ImmediateConsistency());

        await version2Index.ConfigureAsync();

        // Act
        var reindexTask = version2Index.ReindexAsync((progress, message) =>
        {
            _logger.LogInformation("Reindex Progress {Progress}%: {Message}", progress, message);
            if (progress > 5)
                throw new OperationCanceledException("Test cancellation");
            return Task.CompletedTask;
        });

        // Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reindexTask);
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_WithBatchSize_MigratesAllDocuments()
    {
        // Arrange
        const int numberOfEmployeesToCreate = 250;

        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2)
        {
            ReindexBatchSize = 50
        };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        await version1Repository.AddAsync(EmployeeGenerator.GenerateEmployees(numberOfEmployeesToCreate), o => o.ImmediateConsistency());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version1Index.Name), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(numberOfEmployeesToCreate, countResponse.Count);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);

        // Act
        // A batch size smaller than the total document count forces the Elasticsearch reindex API to
        // issue multiple internal bulk sub-requests; verify all documents still migrate successfully.
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(numberOfEmployeesToCreate, countResponse.Count);
    }

    [Fact]
    public async Task ReindexAsync_WithRequestsPerSecondThrottle_TakesLongerThanUnthrottled()
    {
        // Arrange
        const int numberOfEmployeesToCreate = 200;

        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2)
        {
            ReindexBatchSize = 50,
            ReindexRequestsPerSecond = 25
        };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();

        IEmployeeRepository version1Repository = new EmployeeRepository(_configuration);
        await version1Repository.AddAsync(EmployeeGenerator.GenerateEmployees(numberOfEmployeesToCreate), o => o.ImmediateConsistency());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        // Act
        // With a 50-doc batch throttled to 25 docs/sec, Elasticsearch pauses ~2s between each of the 4
        // batches, so a correctly-throttled reindex takes noticeably longer than an unthrottled one would
        // (which typically completes well under a second locally).
        var sw = Stopwatch.StartNew();
        await version2Index.ReindexAsync();
        sw.Stop();

        // Assert
        Assert.Equal(2, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse);
        Assert.Equal(numberOfEmployeesToCreate, countResponse.Count);

        Assert.True(sw.Elapsed >= TimeSpan.FromSeconds(3), $"Expected throttled reindex to take at least 3s, but took {sw.Elapsed}.");
    }

    private static string GetExpectedEmployeeDailyAliases(IIndex index, DateTime utcNow, DateTime indexDateUtc)
    {
        double totalDays = utcNow.Date.Subtract(indexDateUtc.Date).TotalDays;
        var aliases = new List<string> { index.Name, index.GetIndex(indexDateUtc) };
        if (totalDays <= 30)
            aliases.Add($"{index.Name}-last30days");
        if (totalDays <= 7)
            aliases.Add($"{index.Name}-last7days");
        if (totalDays <= 1)
            aliases.Add($"{index.Name}-today");

        aliases.Sort();
        return String.Join(", ", aliases);
    }

    private string ToJson(object data)
    {
        using var stream = new System.IO.MemoryStream();
        _client.ElasticsearchClientSettings.RequestResponseSerializer.Serialize(data, stream);
        stream.Position = 0;
        using var reader = new System.IO.StreamReader(stream);
        return reader.ReadToEnd();
    }

    [Fact]
    public async Task ReindexTimeSeriesIndex_ConcurrentCalls_OnlyOneReindexes()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(version1Index);

        var utcNow = DateTime.UtcNow;
        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee?.Id);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // Act — launch two concurrent reindex operations
        var task1 = version2Index.ReindexAsync();
        var task2 = version2Index.ReindexAsync();

        await Task.WhenAll(task1, task2);

        // Assert — reindex completed successfully, version bumped
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        var aliasCountResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.Name), TestCancellationToken);
        _logger.LogRequest(aliasCountResponse);
        Assert.True(aliasCountResponse.IsValidResponse);
        Assert.Equal(1, aliasCountResponse.Count);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldVersionedIndexIsKept_AnAppWithTheOldVersionStillWorks()
    {
        // Arrange
        var version1Index = new UpgradeableEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new UpgradeableEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();
        Assert.True(await RefusesWritesAsync(version1Index.VersionedName));

        // Act - the app starts with a field that needs a new analyzer, for which Elasticsearch closes and opens its index
        Log.Reset();
        var restartedIndex = new UpgradedEmployeeIndex(_configuration, 1);
        await restartedIndex.ConfigureAsync();
        await restartedIndex.MaintainAsync();
        await new EmployeeRepository(restartedIndex).AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        // Assert
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel >= LogLevel.Error);
        var mapping = await _client.Indices.GetMappingAsync<Employee>(d => d.Indices(version1Index.VersionedName), TestCancellationToken);
        Assert.True(mapping.Mappings[version1Index.VersionedName].Mappings.Properties?.TryGetProperty("upgradedField", out var _) is true);
        Assert.True(await RefusesWritesAsync(version1Index.VersionedName));
        Assert.Equal(1, await CountAsync(version1Index.VersionedName));
        Assert.Equal(2, await CountAsync(version2Index.VersionedName));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldDailyIndexIsKept_AnAppWithTheOldVersionStillWorks()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        var utcNow = DateTime.UtcNow;
        string oldIndex = version1Index.GetVersionedIndex(utcNow, 1);
        string newIndex = version2Index.GetVersionedIndex(utcNow, 2);

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        IEmployeeRepository repository = new EmployeeRepository(version1Index);
        await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ReindexAsync();
        Assert.True(await RefusesWritesAsync(oldIndex));

        // Act
        Log.Reset();
        await version1Index.ConfigureAsync();
        await version1Index.MaintainAsync();
        await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());

        // Assert
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel >= LogLevel.Error);
        Assert.True(await RefusesWritesAsync(oldIndex));
        Assert.Equal(1, await CountAsync(oldIndex));
        Assert.Equal(2, await CountAsync(newIndex));
    }

    [Fact]
    public async Task ReindexAsync_VersionedIndexWithAliasSettings_KeepsAliasDefinitions()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());

        // Act & Assert
        await AssertReindexKeepsAliasDefinitionsAsync(version1Index, version2Index, version1Index.VersionedName, version2Index.VersionedName, DateTime.UtcNow);
    }

    [Fact]
    public async Task ReindexAsync_DailyIndexWithAliasSettings_KeepsAliasDefinitions()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2);

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();

        var utcNow = DateTime.UtcNow;

        // Act & Assert
        await AssertReindexKeepsAliasDefinitionsAsync(version1Index, version2Index, version1Index.GetVersionedIndex(utcNow, 1), version2Index.GetVersionedIndex(utcNow, 2), utcNow);
    }

    [Fact]
    public async Task ReindexAsync_MonthlyIndexWithAliasSettings_KeepsAliasDefinitions()
    {
        // Arrange
        var version1Index = new MonthlyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new MonthlyEmployeeIndex(_configuration, 2);

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();

        var utcNow = DateTime.UtcNow;

        // Act & Assert
        await AssertReindexKeepsAliasDefinitionsAsync(version1Index, version2Index, version1Index.GetVersionedIndex(utcNow, 1), version2Index.GetVersionedIndex(utcNow, 2), utcNow);
    }

    [Theory]
    [InlineData("""{"range":{"createdUtc":{"gte":"2024-01-01T00:00:00","lt":"2024-02-01T00:00:00"}}}""", new[] { "c", "d" })]
    [InlineData("""{"range":{"createdUtc":{"gte":"2024-01-01T00:00:00","lt":"2024-02-01T00:00:00","time_zone":"-06:00"}}}""", new[] { "d", "e" })]
    public async Task ReindexAsync_WithDateFilterOnAlias_MatchesSameDocuments(string filter, string[] expectedIds)
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();

        IEmployeeRepository repository = new EmployeeRepository(version1Index);
        await repository.AddAsync(
        [
            EmployeeGenerator.Generate(id: "a", createdUtc: new DateTime(2023, 12, 31, 12, 0, 0, DateTimeKind.Utc)),
            EmployeeGenerator.Generate(id: "b", createdUtc: new DateTime(2023, 12, 31, 23, 59, 59, DateTimeKind.Utc)),
            EmployeeGenerator.Generate(id: "c", createdUtc: new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc)),
            EmployeeGenerator.Generate(id: "d", createdUtc: new DateTime(2024, 1, 1, 6, 0, 0, DateTimeKind.Utc)),
            EmployeeGenerator.Generate(id: "e", createdUtc: new DateTime(2024, 2, 1, 0, 0, 0, DateTimeKind.Utc)),
            EmployeeGenerator.Generate(id: "f", createdUtc: new DateTime(2024, 2, 1, 6, 0, 0, DateTimeKind.Utc))
        ], o => o.ImmediateConsistency());

        const string alias = "employees-january";
        await AddFilteredAliasAsync(version1Index.VersionedName, alias, filter);
        var expectedAliases = await GetAliasDefinitionsAsync(version1Index.VersionedName);
        Assert.Equal(expectedIds, await GetIdsAsync(alias));

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        // Assert
        // The offset that a rewritten date would get depends on the machine, so the documents alone don't prove that the filter is unchanged.
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(version2Index.VersionedName));
        Assert.Equal(expectedIds, await GetIdsAsync(alias));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReindexAsync_WhenNewVersionDeclaresAlias_UsesNewDefinition(bool oldFilterFitsNewMapping)
    {
        // Arrange
        const string alias = "employees-visible";
        var version1Index = CreateVersionWithAgeMapping(1, p => p.Keyword(e => e.Age));
        await version1Index.DeleteAsync();

        var version2Index = CreateVersionWithAgeMapping(2, p =>
        {
            if (oldFilterFitsNewMapping)
                p.Keyword(e => e.Age);
            else
                p.IntegerNumber(e => e.Age);
        }, a => a.Add(alias, d => d.Filter(f => f.Term(t => t.Field("age").Value(35)))));
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await AddEmployeesWithAgeAsync(version1Index);

        // Elasticsearch rejects a prefix filter on a number.
        await AddFilteredAliasAsync(version1Index.VersionedName, alias, """{"prefix":{"age":"2"}}""");
        Assert.Equal(["age25"], await GetIdsAsync(alias));

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        var declaredAliases = await GetAliasDefinitionsAsync(version2Index.VersionedName);
        Assert.Equal(alias, Assert.Single(declaredAliases).Key);

        // Act
        await version2Index.ReindexAsync();

        // Assert
        var actualAliases = await GetAliasDefinitionsAsync(version2Index.VersionedName);
        AssertJsonEquals(declaredAliases[alias], actualAliases[alias]);
        Assert.Equal(["age35"], await GetIdsAsync(alias));
        Assert.Equal(["age25", "age35"], await GetIdsAsync(version2Index.Name));
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains(alias) && l.Message.Contains("\"prefix\""));
        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_WhenAliasFilterDoesNotFitNewMapping_StopsUntilNewIndexHasAlias()
    {
        // Arrange
        const string alias = "employees-visible";
        var version1Index = CreateVersionWithAgeMapping(1, p => p.Keyword(e => e.Age));
        await version1Index.DeleteAsync();

        var version2Index = CreateVersionWithAgeMapping(2, p => p.IntegerNumber(e => e.Age));
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await AddEmployeesWithAgeAsync(version1Index);
        await AddFilteredAliasAsync(version1Index.VersionedName, alias, """{"prefix":{"age":"2"}}""");
        var expectedAliases = await GetAliasDefinitionsAsync(version1Index.VersionedName);

        // Act
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => version2Index.ReindexAsync());

        // Assert
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(version1Index.VersionedName));
        Assert.Empty(await GetAliasDefinitionsAsync(version2Index.VersionedName));
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // Act
        await AddFilteredAliasAsync(version2Index.VersionedName, alias, """{"range":{"age":{"gte":20,"lt":30}}}""");
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(["age25"], await GetIdsAsync(alias));
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task ReindexAsync_WhenAliasesHaveAlreadyMoved_KeepsAliasDefinitions()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await AddAliasesWithSettingsAsync(version1Index.Name, version1Index.VersionedName, EmployeeGenerator.DefaultCompanyId);
        var expectedAliases = await GetAliasDefinitionsAsync(version1Index.VersionedName);

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        await reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1));
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(version2Index.VersionedName));

        // Act
        await reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1));

        // Assert
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(version2Index.VersionedName));
    }

    [Fact]
    public async Task ReindexAsync_WithIndexNameThatNeedsEscaping_KeepsAliasDefinitions()
    {
        // Arrange
        const string oldIndex = "employees%2b-v1";
        const string newIndex = "employees%2b-v2";
        await using AsyncDisposableAction _ = new(async () => await _client.Indices.DeleteAsync(Indices.Parse($"{oldIndex},{newIndex}"), d => d.IgnoreUnavailable()));
        foreach (string index in new[] { oldIndex, newIndex })
        {
            var response = await _client.Indices.CreateAsync(index, d => d.Settings(s => s.NumberOfReplicas(0).NumberOfShards(1)), TestCancellationToken);
            Assert.True(response.IsValidResponse, response.GetErrorMessage());
        }

        await AddAliasesWithSettingsAsync("employees%2b", oldIndex, EmployeeGenerator.DefaultCompanyId);
        var expectedAliases = await GetAliasDefinitionsAsync(oldIndex);

        // Act
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        await reindexer.ReindexAsync(new ReindexWorkItem { OldIndex = oldIndex, NewIndex = newIndex, Alias = "employees%2b" });

        // Assert
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(newIndex));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ReindexAsync_WhenAliasesCannotBeRead_KeepsAliasesOnOldIndex(int failingVersion)
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        await AddAliasesWithSettingsAsync(version1Index.Name, version1Index.VersionedName, EmployeeGenerator.DefaultCompanyId);
        var expectedAliases = await GetAliasDefinitionsAsync(version1Index.VersionedName);

        var node = _client.ElasticsearchClientSettings.NodePool.Nodes.First().Uri;
        var requestInvoker = new HttpRequestInvoker((handler, _) => new FailedAliasLookupHandler(handler, failingVersion == 1 ? version1Index.VersionedName : version2Index.VersionedName));
        using var settings = new ElasticsearchClientSettings(new SingleNodePool(node), requestInvoker);
        var reindexer = new ElasticReindexer(new ElasticsearchClient(settings), _serializer, _logger);

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1)));

        // Assert
        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(version1Index.VersionedName));
        Assert.Empty(await GetAliasDefinitionsAsync(version2Index.VersionedName));
    }

    [Fact]
    public async Task ReindexAsync_WithPathAndQueryStringInClientSettings_MovesAliases()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();

        var node = _client.ElasticsearchClientSettings.NodePool.Nodes.First().Uri;
        var requestInvoker = new HttpRequestInvoker((handler, _) => new GatewayHandler(handler));
        using var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri(node, "/gateway")), requestInvoker)
            .GlobalQueryStringParameters(new NameValueCollection { ["human"] = "true" });
        var reindexer = new ElasticReindexer(new ElasticsearchClient(settings), _serializer, _logger);

        // Act
        await reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1));

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
    }

    private async Task AssertReindexKeepsAliasDefinitionsAsync(IIndex version1Index, IIndex version2Index, string oldIndex, string newIndex, DateTime createdUtc)
    {
        string companyId = ObjectId.GenerateNewId().ToString();
        IEmployeeRepository repository = new EmployeeRepository(version1Index);
        await repository.AddAsync(
        [
            EmployeeGenerator.Generate(companyId: companyId, createdUtc: createdUtc),
            EmployeeGenerator.Generate(companyId: ObjectId.GenerateNewId().ToString(), createdUtc: createdUtc)
        ], o => o.ImmediateConsistency());

        string filteredAlias = await AddAliasesWithSettingsAsync(version1Index.Name, oldIndex, companyId);
        var expectedAliases = await GetAliasDefinitionsAsync(oldIndex);
        Assert.Equal(1, await CountAsync(filteredAlias));
        Assert.Equal(2, await CountAsync(oldIndex));

        await version2Index.ConfigureAsync();
        await version2Index.ReindexAsync();

        AssertJsonEquals(expectedAliases, await GetAliasDefinitionsAsync(newIndex));
        Assert.Equal(1, await CountAsync(filteredAlias));
        Assert.Equal(2, await CountAsync(newIndex));
    }

    private VersionedEmployeeIndex CreateVersionWithAgeMapping(int version, Action<PropertiesDescriptor<Employee>> mapAge, Action<FluentDictionaryOfNameAlias>? configureAliases = null)
    {
        return new VersionedEmployeeIndex(_configuration, version, d =>
        {
            d.Settings(s => s.NumberOfReplicas(0).NumberOfShards(1));
            d.Mappings<Employee>(m => m.Properties(p =>
            {
                p.SetupDefaults();
                mapAge(p);
            }));

            if (configureAliases is not null)
                d.Aliases(configureAliases);
        });
    }

    private static Task AddEmployeesWithAgeAsync(IIndex index)
    {
        IEmployeeRepository repository = new EmployeeRepository(index);
        return repository.AddAsync([EmployeeGenerator.Generate(id: "age25", age: 25), EmployeeGenerator.Generate(id: "age35", age: 35)], o => o.ImmediateConsistency());
    }

    private async Task AddFilteredAliasAsync(string index, string alias, string filter)
    {
        // Sent as text, because the client would rewrite the filter.
        string body = $$$"""{"actions":[{"add":{"index":"{{{index}}}","alias":"{{{alias}}}","filter":{{{filter}}} }}]}""";
        var response = await _client.Transport.PostAsync<UpdateAliasesResponse>("/_aliases", PostData.String(body), TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());
    }

    private async Task<string> AddAliasesWithSettingsAsync(string name, string index, string companyId)
    {
        string filteredAlias = $"{name}-filtered";
        Query filter = new TermQuery { Field = "companyId", Value = companyId };

        var response = await _client.Indices.UpdateAliasesAsync(a => a.Actions(
        [
            new IndexUpdateAliasesAction { Add = new AddAction { Index = index, Alias = name, Filter = filter } },
            new IndexUpdateAliasesAction { Add = new AddAction { Index = index, Alias = filteredAlias, Filter = filter, IndexRouting = "1", SearchRouting = "1,2" } },
            new IndexUpdateAliasesAction { Add = new AddAction { Index = index, Alias = $"{name}-hidden", IsHidden = true, IsWriteIndex = true } }
        ]), TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());

        return filteredAlias;
    }

    private async Task<JsonObject> GetAliasDefinitionsAsync(string index)
    {
        var response = await _client.Indices.GetAliasAsync((Indices)index, cancellationToken: TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());

        // Compares what Elasticsearch returned, so that a setting the client doesn't know can't go missing unnoticed.
        var aliases = JsonNode.Parse(response.ApiCallDetails.ResponseBodyInBytes)?[index]?["aliases"]?.AsObject();
        Assert.NotNull(aliases);
        return aliases;
    }

    private static void AssertJsonEquals(JsonNode? expected, JsonNode? actual)
    {
        Assert.True(JsonNode.DeepEquals(expected, actual), $"Expected: {expected}\nActual: {actual}");
    }

    private async Task<bool> RefusesWritesAsync(string index)
    {
        var response = await _client.Indices.GetSettingsAsync((Indices)index, cancellationToken: TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());
        return response.Settings[index].Settings?.Index?.Blocks?.Write is true;
    }

    private async Task<string[]> GetIdsAsync(string index)
    {
        var response = await _client.SearchAsync<Employee>(d => d.Indices(index), TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());
        return response.Hits.Select(h => h.Id!).Order().ToArray();
    }

    private async Task<long> CountAsync(string index)
    {
        var response = await _client.CountAsync<Employee>(d => d.Indices(index), TestCancellationToken);
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.GetErrorMessage());
        return response.Count;
    }

    /// <summary>Only forwards requests that have the path and the query string of the client settings.</summary>
    private sealed class GatewayHandler(HttpMessageHandler innerHandler) : DelegatingHandler(innerHandler)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = new UriBuilder(request.RequestUri!);
            if (!uri.Path.StartsWith("/gateway/") || !uri.Query.Contains("human=true"))
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request, Content = new StringContent("not found") });

            uri.Path = uri.Path["/gateway".Length..];
            request.RequestUri = uri.Uri;
            return base.SendAsync(request, cancellationToken);
        }
    }

    private sealed class FailedAliasLookupHandler(HttpMessageHandler innerHandler, string index) : DelegatingHandler(innerHandler)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == System.Net.Http.HttpMethod.Get && String.Equals(request.RequestUri!.AbsolutePath, $"/{index}/_alias"))
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.InternalServerError) { RequestMessage = request });

            return base.SendAsync(request, cancellationToken);
        }
    }
}
