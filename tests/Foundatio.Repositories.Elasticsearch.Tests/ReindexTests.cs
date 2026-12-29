using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.AsyncEx;
using Foundatio.Lock;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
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
        await Assert.ThrowsAsync<RepositoryException>(() => newIndex.ReindexAsync());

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

        // Add a document and ensure it is copied as well.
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

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WhenAnInterruptedReindexCopiedTheNewestDocument_CopiesTheOlderOnes(bool hasTimestampField)
    {
        // Arrange - Elasticsearch copies documents in no particular order, so the newest one can arrive first
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();

        var oldest = GenerateEmployee("oldest", DateTime.UtcNow.AddDays(-2));
        var newest = GenerateEmployee("newest", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, oldest);
        await IndexAsync(version1Index.VersionedName, newest);
        await IndexAsync(version2Index.VersionedName, newest);

        var workItem = new ReindexWorkItem
        {
            OldIndex = version1Index.VersionedName,
            NewIndex = version2Index.VersionedName,
            Alias = version2Index.Name,
            TimestampField = hasTimestampField ? version2Index.CreateReindexWorkItem(1).TimestampField : null
        };

        // Act
        await new ElasticReindexer(_client, _serializer, _logger).ReindexAsync(workItem);

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("oldest", await GetEmployeeNameAsync(version2Index.VersionedName, oldest.Id));
        Assert.Equal("newest", await GetEmployeeNameAsync(version2Index.VersionedName, newest.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheAliasHasAlreadyMoved_KeepsBothIndexesAsTheyAre()
    {
        // Arrange - a queue can deliver the work item again after a crash that left the old index behind
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = false };
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();

        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-2));
        await IndexAsync(version1Index.VersionedName, employee);
        await version2Index.ReindexAsync();
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        var changedEmployee = GenerateEmployee("changed since", DateTime.UtcNow);
        changedEmployee.Id = employee.Id;
        await IndexAsync(version2Index.VersionedName, changedEmployee);

        // Act
        version2Index.DiscardIndexesOnReindex = true;
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        await reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1));

        // Assert
        Assert.Equal("changed since", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
        Assert.Equal("original", await GetEmployeeNameAsync(version1Index.VersionedName, employee.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheNewVersionDeclaresTheAlias_StillCopiesTheDocuments()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2, idx => idx.Settings(s => s.NumberOfReplicas(0).NumberOfShards(1)).Aliases(a => a.Add("employees", _ => { })));
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();

        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-2));
        await IndexAsync(version1Index.VersionedName, employee);

        // Act
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal("original", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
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

        var ex = await Assert.ThrowsAsync<RepositoryException>(() => version2Index.ReindexAsync());
        Assert.Contains($"1 document(s) could not be copied, see {version2Index.VersionedName}-error", ex.Message);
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
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => version22Index.ReindexAsync());
        Assert.Contains("script_exception", ex.Message);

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
    public async Task ReindexAsync_WhenADocumentIsRejectedAndTheClientDoesNotBufferResponses_KeepsTheAlias()
    {
        // Arrange - the new mapping rejects the document
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2, createMappings: m => m.Dynamic(DynamicMapping.False).Properties(p => p.IntegerNumber(e => e.Id)));
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        await version2Index.ConfigureAsync();

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => CreateReindexerWithDefaultClient().ReindexAsync(version2Index.CreateReindexWorkItem(1)));

        // Assert
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheScriptFailsAndTheClientDoesNotBufferResponses_KeepsTheAlias()
    {
        // Arrange - the script of version 22 doesn't compile, so nothing is copied
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version22Index = new VersionedEmployeeIndex(_configuration, 22);
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        await version22Index.ConfigureAsync();

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => CreateReindexerWithDefaultClient().ReindexAsync(version22Index.CreateReindexWorkItem(1)));

        // Assert
        Assert.Equal(1, await version22Index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task ReindexAsync_WhenTheCopyIsCanceled_ThrowsAndKeepsTheAlias()
    {
        // Arrange - throttled so that the copy is still running when it is canceled
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.GenerateEmployees(20), o => o.ImmediateConsistency());
        await version2Index.ConfigureAsync();
        var workItem = version2Index.CreateReindexWorkItem(1) with { ReindexBatchSize = 1, ReindexRequestsPerSecond = 1 };
        bool isCanceled = false;

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => new ElasticReindexer(_client, _serializer, _logger).ReindexAsync(workItem, async (progress, _) =>
        {
            if (isCanceled || progress is 0)
                return;

            isCanceled = true;
            var response = await _client.Tasks.ListAsync(d => d.Actions("*reindex"), TestCancellationToken);
            foreach (var taskId in response.Nodes!.Values.SelectMany(n => n.Tasks.Keys))
                await _client.Tasks.CancelAsync(d => d.TaskId(taskId), TestCancellationToken);
        }));

        // Assert
        Assert.Contains("of 20 documents were processed", ex.Message);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheProgressCallbackFails_StopsTheCopy()
    {
        // Arrange - throttled so that the copy is still running when the callback fails
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.GenerateEmployees(20), o => o.ImmediateConsistency());
        await version2Index.ConfigureAsync();
        var workItem = version2Index.CreateReindexWorkItem(1) with { ReindexBatchSize = 1, ReindexRequestsPerSecond = 1 };

        // Act
        await Assert.ThrowsAsync<ApplicationException>(() => new ElasticReindexer(_client, _serializer, _logger).ReindexAsync(workItem, (progress, _) =>
            progress > 0 ? throw new ApplicationException("Random Error") : Task.CompletedTask));

        // Assert - otherwise it would write to the new index while the next run copies
        var response = await _client.Tasks.ListAsync(d => d.Actions("*reindex"), TestCancellationToken);
        Assert.Empty(response.Nodes!.Values.SelectMany(n => n.Tasks.Keys));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheScriptDeletesDocuments_Completes()
    {
        // Arrange
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("keep", DateTime.UtcNow.AddDays(-1)));
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("drop", DateTime.UtcNow.AddDays(-1)));
        var workItem = version2Index.CreateReindexWorkItem(1) with { Script = "if (ctx._source.name == 'drop') ctx.op = 'delete'" };

        // Act
        await new ElasticReindexer(_client, _serializer, _logger).ReindexAsync(workItem);

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), TestCancellationToken);
        Assert.Equal(1, countResponse.Count);
    }

    [Fact]
    public async Task ReindexAsync_WhenAPartitionFails_ReindexesTheOthersAndThrows()
    {
        // Arrange - the new partition for yesterday rejects every document
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        var utcToday = DateTime.UtcNow;
        var yesterday = utcToday.AddDays(-1);
        var repository = new EmployeeRepository(version1Index);
        await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: yesterday), o => o.ImmediateConsistency());
        await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcToday), o => o.ImmediateConsistency());
        await _client.Indices.CreateAsync(version2Index.GetVersionedIndex(yesterday), d => d.Mappings<Employee>(m => m.Dynamic(DynamicMapping.False).Properties(p => p.IntegerNumber(e => e.Id))), TestCancellationToken);

        // Act
        var ex = await Assert.ThrowsAsync<AggregateException>(() => version2Index.ReindexAsync());

        // Assert
        Assert.Contains(version2Index.GetVersionedIndex(yesterday), Assert.IsType<RepositoryException>(Assert.Single(ex.InnerExceptions)).Message);
        Assert.True((await _client.Indices.ExistsAsync(version1Index.GetVersionedIndex(yesterday), cancellationToken: TestCancellationToken)).Exists);
        Assert.False((await _client.Indices.ExistsAsync(version1Index.GetVersionedIndex(utcToday), cancellationToken: TestCancellationToken)).Exists);
        Assert.True((await _client.Indices.ExistsAsync(version2Index.GetVersionedIndex(utcToday), cancellationToken: TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task ReindexAsync_WhenAnIndexOfTheConfigurationFails_ReindexesTheOthersOnceAndThrows()
    {
        // Arrange - the script of version 22 doesn't compile
        await new VersionedEmployeeIndex(_configuration, 1).ConfigureAsync();
        await new EmployeeRepository(_configuration).AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        var failingIndex = new VersionedEmployeeIndex(_configuration, 22);
        await failingIndex.ConfigureAsync();

        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
        int started = 0;

        // Act
        var ex = await Assert.ThrowsAsync<AggregateException>(() => _configuration.ReindexAsync([failingIndex, version2Index], (_, message) =>
        {
            if (message is "Starting reindex...")
                started++;

            return Task.CompletedTask;
        }));

        // Assert
        Assert.Contains(failingIndex.VersionedName, Assert.IsType<RepositoryException>(Assert.Single(ex.InnerExceptions)).Message);
        Assert.Equal(2, started);
        Assert.Equal(1, await failingIndex.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WithOutdatedDailyIndex_DoesNotQueueAWorkItem()
    {
        // Arrange
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await using AsyncDisposableAction _ = new(() => version2Index.DeleteAsync());
        await new EmployeeRepository(version1Index).AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());

        // Act
        await _configuration.ConfigureIndexesAsync([version2Index]);

        // Assert - a work item describes a single index, so it would always fail
        Assert.Equal(0, (await _workItemQueue.GetQueueStatsAsync()).Enqueued);
    }

    [Fact]
    public async Task ReindexAsync_WhenADocumentChangesAfterTheAliasMoved_KeepsTheChange()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, employee);

        // Act
        await version2Index.ReindexAsync(async (progress, message) =>
        {
            if (progress is 91)
                await IndexAsync(version2Index.Name, EmployeeGenerator.Generate(employee.Id, "changed during the copy", updatedUtc: DateTime.UtcNow));
            else if (message!.StartsWith("Updated aliases"))
                await IndexAsync(version2Index.Name, EmployeeGenerator.Generate(employee.Id, "changed after the switch", updatedUtc: DateTime.UtcNow));
        });

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("changed after the switch", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhenAChangeBeforeTheReindexIsNotRefreshedYet_CopiesTheChange()
    {
        // Arrange - the change is older than the start of the reindex, so the second pass doesn't look for it
        var version1Index = new VersionedEmployeeIndex(_configuration, 1, idx => idx.Settings(s => s.NumberOfReplicas(0).NumberOfShards(1).RefreshInterval(Duration.MinusOne)));
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, employee);
        var changedEmployee = EmployeeGenerator.Generate(employee.Id, "changed", updatedUtc: DateTime.UtcNow.AddMinutes(-1));
        Assert.Equal(200, await TryIndexAsync(version1Index.VersionedName, changedEmployee));

        // Act
        await version2Index.ReindexAsync();

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("changed", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhenAWriteDuringTheCopyHasAnOlderDate_CopiesTheChange()
    {
        // Arrange - the application set the date before the reindex started, but the write arrived later
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, employee);

        // Act
        await version2Index.ReindexAsync(async (progress, _) =>
        {
            if (progress is 91)
                await IndexAsync(version2Index.Name, EmployeeGenerator.Generate(employee.Id, "changed", updatedUtc: DateTime.UtcNow.AddMinutes(-1)));
        });

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("changed", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WhenAWriteDuringTheCopyIsOlderThanStartUtc_CopiesItOnlyBeforeTheAliasMoves(bool hasAliasMoved)
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-10));
        await IndexAsync(version1Index.VersionedName, employee);
        var workItem = version2Index.CreateReindexWorkItem(1) with { StartUtc = DateTime.UtcNow.AddDays(-1) };
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        if (hasAliasMoved)
        {
            await reindexer.ReindexAsync(workItem with { StartUtc = null, DeleteOld = false });
            await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(version1Index.VersionedName, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), TestCancellationToken);
            await IndexAsync(version2Index.Name, EmployeeGenerator.Generate(employee.Id, "in use", updatedUtc: DateTime.UtcNow));
        }

        // Act
        await reindexer.ReindexAsync(workItem, async (progress, _) =>
        {
            if (progress is 91)
                await IndexAsync(version1Index.VersionedName, EmployeeGenerator.Generate(employee.Id, "changed", updatedUtc: DateTime.UtcNow.AddDays(-10)));
        });

        // Assert
        Assert.Equal(hasAliasMoved ? "in use" : "changed", await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhileItCatchesUp_AcceptsWrites()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, employee);
        var statusCodes = new List<int?>();
        string? lastAccepted = null;

        // Act
        await version2Index.ReindexAsync(async (progress, _) =>
        {
            if (progress is not (91 or 92))
                return;

            string name = $"change {statusCodes.Count}";
            int? statusCode = await TryIndexAsync(version2Index.Name, EmployeeGenerator.Generate(employee.Id, name, updatedUtc: DateTime.UtcNow));
            statusCodes.Add(statusCode);
            if (statusCode is 200)
                lastAccepted = name;
        });

        // Assert
        Assert.True(statusCodes.Count > 1);
        Assert.All(statusCodes, statusCode => Assert.Equal(200, statusCode));
        Assert.Equal(lastAccepted, await GetEmployeeNameAsync(version2Index.VersionedName, employee.Id));
    }

    [Fact]
    public async Task ReindexAsync_WhenAnEarlierRunDiedDuringTheSwitch_AllowsWritesBeforeItCopies()
    {
        // Arrange - the first run never continues after it has blocked the writes
        var version1Index = new VersionedEmployeeIndex(_configuration, 1, createMappings: m => m.Meta(d => d.Add("owner", "application")));
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));
        var workItem = version2Index.CreateReindexWorkItem(1);
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        var isBlocked = new TaskCompletionSource();
        _ = reindexer.ReindexAsync(workItem, (_, message) =>
        {
            if (!message!.StartsWith("Old Docs"))
                return Task.CompletedTask;

            isBlocked.SetResult();
            return new TaskCompletionSource().Task;
        });
        await isBlocked.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);
        Assert.Equal(403, await TryIndexAsync(version2Index.Name, GenerateEmployee("refused", DateTime.UtcNow)));
        int? statusCode = null;
        IDictionary<string, object>? meta = null;

        // Act
        await reindexer.ReindexAsync(workItem, async (_, message) =>
        {
            if (message is not "Starting reindex...")
                return;

            statusCode = await TryIndexAsync(version2Index.Name, GenerateEmployee("accepted", DateTime.UtcNow));
            var response = await _client.Indices.GetMappingAsync((Indices)version1Index.VersionedName, TestCancellationToken);
            meta = response.Mappings[version1Index.VersionedName].Mappings.Meta;
        });

        // Assert
        Assert.Equal(201, statusCode);
        Assert.Equal("application", Assert.Single(meta!, m => m.Key is "owner").Value.ToString());
        Assert.Single(meta!);
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), TestCancellationToken);
        Assert.Equal(2, countResponse.Count);
    }

    [Fact]
    public async Task ReindexAsync_WhenSomeoneAllowsWritesDuringTheSwitch_KeepsTheAlias()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));

        // Act - a write that is accepted now would be missing from the new index
        await Assert.ThrowsAsync<RepositoryException>(() => version2Index.ReindexAsync(async (_, message) =>
        {
            if (message!.StartsWith("Old Docs"))
                await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(version1Index.VersionedName, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), TestCancellationToken);
        }));

        // Assert
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        await IndexAsync(version2Index.Name, GenerateEmployee("after the failure", DateTime.UtcNow));
    }

    [Fact]
    public async Task ReindexAsync_WhenAWriteIsAcceptedDuringTheSwitch_KeepsTheAlias()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        var employee = GenerateEmployee("original", DateTime.UtcNow.AddDays(-1));
        await IndexAsync(version1Index.VersionedName, employee);

        // Act - neither the document counts nor the block show that a document has changed
        await Assert.ThrowsAsync<RepositoryException>(() => version2Index.ReindexAsync(async (_, message) =>
        {
            if (!message!.StartsWith("Old Docs"))
                return;

            await _client.Indices.PutSettingsAsync(new PutIndicesSettingsRequest(version1Index.VersionedName, new IndexSettings { Blocks = new IndexSettingBlocks { Write = false } }), TestCancellationToken);
            await IndexAsync(version1Index.VersionedName, EmployeeGenerator.Generate(employee.Id, "changed", updatedUtc: DateTime.UtcNow));
            await _client.Indices.AddBlockAsync(version1Index.VersionedName, IndicesBlockOptions.Write, TestCancellationToken);
        }));

        // Assert
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("changed", await GetEmployeeNameAsync(version2Index.Name, employee.Id));
    }

    [Theory]
    [InlineData(50)]
    [InlineData(15_000)]
    [InlineData(25_000)]
    public async Task ReindexAsync_WhenShardsHaveDifferentSequenceNumbers_CopiesEveryChange(int count)
    {
        // Arrange - one shard has many more writes than the other one
        var version1Index = new VersionedEmployeeIndex(_configuration, 1, idx => idx.Settings(s => s.NumberOfReplicas(0).NumberOfShards(2)));
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        async Task WriteAsync(IEnumerable<string> ids, string name)
        {
            var response = await _client.IndexManyAsync(ids.Select(id => EmployeeGenerator.Generate(id, name, updatedUtc: DateTime.UtcNow)), version2Index.Name, TestCancellationToken);
            Assert.True(response.IsValidResponse);
        }

        var ids = Enumerable.Range(0, count).Select(i => $"employee-{i}").ToList();
        await WriteAsync(ids, "original");
        await WriteAsync(Enumerable.Repeat(ids[0], count), "original");

        // Act
        await version2Index.ReindexAsync(async (progress, _) =>
        {
            if (progress is 91)
                await WriteAsync(ids, "changed");
        });

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        var response = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName).Query(q => q.Match(m => m.Field(e => e.Name).Query("changed"))), TestCancellationToken);
        Assert.Equal(count, response.Count);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ReindexAsync_WhileOthersWrite_KeepsEveryAcceptedWrite(int shards)
    {
        // Arrange - every document is added, and updated once a little later
        var version1Index = new VersionedEmployeeIndex(_configuration, 1, idx => idx.Settings(s => s.NumberOfReplicas(0).NumberOfShards(shards)));
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        var accepted = new ConcurrentDictionary<string, string?>();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        async Task WriteAsync(string id, string name)
        {
            int? statusCode = await TryIndexAsync(version2Index.Name, EmployeeGenerator.Generate(id, name, updatedUtc: DateTime.UtcNow));
            if (statusCode is 200 or 201)
                accepted[id] = name;
            else
                Assert.Equal(403, statusCode);
        }

        var writers = Enumerable.Range(0, 8).Select(writer => Task.Run(async () =>
        {
            for (int i = 0; !stop.IsCancellationRequested; i++)
            {
                await WriteAsync($"{writer}-{i}", "added");
                if (i >= 10)
                    await WriteAsync($"{writer}-{i - 10}", "updated");
                await Task.Delay(TimeSpan.FromMilliseconds(2), TestCancellationToken);
            }
        }, TestCancellationToken)).ToList();

        // Act
        try
        {
            await version2Index.ReindexAsync();
            await Task.Delay(TimeSpan.FromMilliseconds(200), TestCancellationToken);
        }
        finally
        {
            await stop.CancelAsync();
            await Task.WhenAll(writers);
        }

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        await _client.Indices.RefreshAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken);
        var response = await _client.SearchAsync<Employee>(d => d.Indices(version2Index.VersionedName).Size(10_000), TestCancellationToken);
        Assert.Empty(accepted.Except(response.Documents.Select(e => KeyValuePair.Create(e.Id, e.Name))));
    }

    [Fact]
    public async Task ReindexAsync_WhileItSwitches_RefusesWrites()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        version2Index.DiscardIndexesOnReindex = false;
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));
        int? statusCodeDuringSwitch = null;

        // Act
        await version2Index.ReindexAsync(async (_, message) =>
        {
            if (message!.StartsWith("Old Docs"))
                statusCodeDuringSwitch = await TryIndexAsync(version2Index.Name, GenerateEmployee("during the switch", DateTime.UtcNow));
        });

        // Assert - the old index still refuses writes, because they would be missing from the new one
        Assert.Equal(403, statusCodeDuringSwitch);
        Assert.Equal(403, await TryIndexAsync(version1Index.VersionedName, GenerateEmployee("too late", DateTime.UtcNow)));
        await IndexAsync(version2Index.Name, GenerateEmployee("after the switch", DateTime.UtcNow));
    }

    [Fact]
    public async Task ReindexAsync_WhenItFailsDuringTheSwitch_AllowsWritesAgain()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));

        // Act
        await Assert.ThrowsAsync<ApplicationException>(() => version2Index.ReindexAsync((_, message) =>
            message!.StartsWith("Old Docs") ? throw new ApplicationException("Random Error") : Task.CompletedTask));

        // Assert
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        await IndexAsync(version2Index.Name, GenerateEmployee("after the failure", DateTime.UtcNow));
    }

    [Theory]
    [InlineData(91)]
    [InlineData(92)]
    public async Task ReindexAsync_WhenCopyingAChangeFailsAndTheWorkItemRunsAgain_CopiesEveryChange(int failingProgress)
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("changed", "original"));
        await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("rejected", "original"));
        var workItem = version2Index.CreateReindexWorkItem(1) with { Script = "if (ctx._source.name == 'invalid') { throw new Exception('Random Error') }" };
        var reindexer = new ElasticReindexer(_client, _serializer, _logger);
        bool isRejected = false;

        // Act & Assert - the alias hasn't moved, so the work item isn't treated as done when it runs again
        await Assert.ThrowsAsync<RepositoryException>(() => reindexer.ReindexAsync(workItem, async (progress, _) =>
        {
            if (progress is 91)
                await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("changed", "change during the copy", updatedUtc: DateTime.UtcNow));

            if (progress == failingProgress && !isRejected)
            {
                isRejected = true;
                await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("rejected", "invalid", updatedUtc: DateTime.UtcNow));
            }
        }));
        Assert.True(isRejected);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // Act
        await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("rejected", "corrected", updatedUtc: DateTime.UtcNow));
        await reindexer.ReindexAsync(workItem);

        // Assert
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        Assert.Equal("change during the copy", await GetEmployeeNameAsync(version2Index.VersionedName, "changed"));
        Assert.Equal("corrected", await GetEmployeeNameAsync(version2Index.VersionedName, "rejected"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReindexAsync_WhenTheAliasUpdateHasNoValidResponse_ChecksIfItWasApplied(bool isApplied)
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));
        var requestInvoker = new HttpRequestInvoker((handler, _) => new UnavailableAliasUpdateHandler(handler, isApplied));
        using var settings = new ElasticsearchClientSettings(new SingleNodePool(_client.ElasticsearchClientSettings.NodePool.Nodes.First().Uri), requestInvoker);
        var reindexer = new ElasticReindexer(new ElasticsearchClient(settings), _serializer, _logger);

        // Act
        var ex = await Record.ExceptionAsync(() => reindexer.ReindexAsync(version2Index.CreateReindexWorkItem(1)));

        // Assert - the index in use accepts writes either way
        Assert.Equal(isApplied, ex is null);
        Assert.Equal(isApplied ? 2 : 1, await version2Index.GetCurrentVersionAsync());
        await IndexAsync(version2Index.Name, GenerateEmployee("after the switch", DateTime.UtcNow));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldIndexAlreadyRefusesWrites_KeepsTheBlockIfItFails()
    {
        // Arrange - blocked by an operator, or by an earlier reindex that was interrupted
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version1Index.VersionedName, GenerateEmployee("original", DateTime.UtcNow.AddDays(-1)));
        var response = await _client.Indices.AddBlockAsync(version1Index.VersionedName, IndicesBlockOptions.Write, TestCancellationToken);
        Assert.True(response.IsValidResponse);

        // Act & Assert
        await Assert.ThrowsAsync<ApplicationException>(() => version2Index.ReindexAsync((_, message) =>
            message!.StartsWith("Old Docs") ? throw new ApplicationException("Random Error") : Task.CompletedTask));
        Assert.Equal(403, await TryIndexAsync(version2Index.Name, GenerateEmployee("refused", DateTime.UtcNow)));

        // Act & Assert - running it again finishes the reindex
        await version2Index.ReindexAsync();
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());
        await IndexAsync(version2Index.Name, GenerateEmployee("after the switch", DateTime.UtcNow));
    }

    [Fact]
    public async Task ReindexAsync_WhenADocumentIsMissingFromTheNewIndex_KeepsTheAlias()
    {
        // Arrange
        var (version1Index, version2Index) = await ConfigureVersionsAsync();
        await IndexAsync(version1Index.VersionedName, EmployeeGenerator.Generate("first", "original"));
        await IndexAsync(version1Index.VersionedName, EmployeeGenerator.Generate("second", "original"));

        // Act
        var ex = await Assert.ThrowsAsync<RepositoryException>(() => version2Index.ReindexAsync(async (progress, _) =>
        {
            if (progress is 91)
                await _client.DeleteAsync<Employee>("second", d => d.Index(version2Index.VersionedName), TestCancellationToken);
        }));

        // Assert
        Assert.Contains("only 1 of 2 documents", ex.Message);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
        await IndexAsync(version2Index.Name, EmployeeGenerator.Generate("third", "after the failure"));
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

        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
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
        Assert.Equal(404, countResponse.ApiCallDetails.HttpStatusCode);
        Assert.Equal(0, countResponse.Count);

        countResponse = await _client.CountAsync<Employee>(d => d.Indices(version2Index.VersionedName), cancellationToken: TestCancellationToken);
        _logger.LogRequest(countResponse);
        Assert.True(countResponse.IsValidResponse, countResponse.GetErrorMessage());
        Assert.Equal(1, countResponse.Count);

        var reindexedEmployee = await repository.GetByIdAsync(employee.Id);
        Assert.NotNull(reindexedEmployee);
        employee.Version = reindexedEmployee.Version; // SeqNo/PrimaryTerm is not preserved across reindex
        Assert.Equal(employee, reindexedEmployee);
        Assert.False((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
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

        // An index that was reindexed keeps empty metadata, because Elasticsearch can't remove it.
        return reader.ReadToEnd().Replace("\"_meta\":{},", String.Empty);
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

    private static Employee GenerateEmployee(string name, DateTime updatedUtc)
    {
        return EmployeeGenerator.Generate(ObjectId.GenerateNewId(updatedUtc).ToString(), name, createdUtc: updatedUtc, updatedUtc: updatedUtc);
    }

    private async Task<(VersionedEmployeeIndex Version1Index, VersionedEmployeeIndex Version2Index)> ConfigureVersionsAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version1Index.ConfigureAsync();
        await version2Index.ConfigureAsync();
        return (version1Index, version2Index);
    }

    /// <summary>Returns the status code of the write, which is 403 if the index refuses it.</summary>
    private async Task<int?> TryIndexAsync(string index, Employee employee)
    {
        var response = await _client.IndexAsync(employee, d => d.Index(index).Id(employee.Id), TestCancellationToken);
        return response.ApiCallDetails.HttpStatusCode;
    }

    private async Task IndexAsync(string index, Employee employee)
    {
        var response = await _client.IndexAsync(employee, d => d.Index(index).Id(employee.Id).Refresh(Refresh.True), TestCancellationToken);
        Assert.True(response.IsValidResponse);
    }

    private async Task<string?> GetEmployeeNameAsync(string index, string id)
    {
        var response = await _client.GetAsync<Employee>(id, d => d.Index(index), TestCancellationToken);
        return response.Source?.Name;
    }

    /// <summary>The configuration of the tests buffers every response, which applications only do for debugging.</summary>
    private ElasticReindexer CreateReindexerWithDefaultClient()
    {
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(_client.ElasticsearchClientSettings.NodePool));
        return new ElasticReindexer(client, _serializer, _logger);
    }

    /// <summary>Answers an alias update with 503, either before or after Elasticsearch has applied it.</summary>
    private sealed class UnavailableAliasUpdateHandler(HttpMessageHandler innerHandler, bool isApplied) : DelegatingHandler(innerHandler)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri!.AbsolutePath is not "/_aliases")
                return await base.SendAsync(request, cancellationToken);

            if (isApplied)
                (await base.SendAsync(request, cancellationToken)).Dispose();

            return new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) { RequestMessage = request };
        }
    }
}
