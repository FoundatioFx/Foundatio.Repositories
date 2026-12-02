using System;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed partial class IndexCompatibilityUpgradeTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SchemaReindexAfterCompatibilityUpgrade_UsesPrefixedPhysicalSource(bool queued)
    {
        // Arrange
        string name = $"compat-then-schema-{Guid.NewGuid():N}";
        var version1 = new ForcedIncompatibleVersionedEmployeeIndex(_configuration, name, 1);
        var version2 = new ForcedIncompatibleVersionedEmployeeIndex(_configuration, name, 2) { QuiesceSourceOnReindex = true };
        await version1.DeleteAsync();
        await version2.DeleteAsync();
        await using AsyncDisposableAction version1Scope = new(() => version1.DeleteAsync());
        await using AsyncDisposableAction version2Scope = new(() => version2.DeleteAsync());
        await version1.ConfigureAsync();
        var repository = new EmployeeRepository(version1);
        var employee = await repository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        var compatibility = Assert.Single(await version1.GetIndexCompatibilityAsync(TestCancellationToken));
        string compatibilityTarget = CompatibilityIndexName.Create(version1.VersionedName, compatibility.ServerMajor);
        RegisterCompatibilityIndex(version1);

        // Act: upgrade the index to the current server major, then run a schema reindex against the result
        await _configuration.UpgradeIndexCompatibilityAsync([version1], cancellationToken: TestCancellationToken);
        var versionedAlias = await _client.Indices.GetAsync((Indices)version1.VersionedName, cancellationToken: TestCancellationToken);
        Assert.Equal(compatibilityTarget, versionedAlias.Indices.Keys.Single().ToString());
        ReplaceRegisteredCompatibilityIndex(version2);
        await version2.ConfigureAsync();
        if (queued)
        {
            var work = version2.CreateReindexWorkItem(1);
            Assert.Equal(version1.VersionedName, work.OldIndex);
            var handler = new ReindexWorkItemHandler(_configuration);
            int copying = 0;
            await using var lease = await handler.GetWorkItemLockAsync(work, TestCancellationToken);
            Assert.NotNull(lease);
            var context = new Foundatio.Jobs.WorkItemContext(work, "compatibility-schema", lease, TestCancellationToken, (progress, message) =>
            {
                if (progress is 0 && String.Equals(message, "Starting reindex...", StringComparison.Ordinal))
                    copying++;
                return Task.CompletedTask;
            });
            await handler.HandleItemAsync(context);
            await handler.HandleItemAsync(context);
            Assert.Equal(1, copying);
        }
        else
        {
            await version2.ReindexAsync(cancellationToken: TestCancellationToken);
        }

        // Assert
        var aliasResponse = await _client.Indices.GetAsync((Indices)name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse, aliasResponse.GetErrorMessage());
        Assert.Equal(version2.VersionedName, aliasResponse.Indices.Keys.Single().ToString());
        var countResponse = await _client.CountAsync<Employee>(d => d.Indices(name), TestCancellationToken);
        Assert.True(countResponse.IsValidResponse, countResponse.GetErrorMessage());
        Assert.Equal(1, countResponse.Count);
        var allIndexesResponse = await _client.Indices.GetAsync(Indices.All,
            d => d.LimitToNamesAndAliases(), TestCancellationToken);
        Assert.DoesNotContain(compatibilityTarget, allIndexesResponse.Indices.Keys.Select(k => k.ToString()));
        var retiredVersionAliasResponse = await _client.Indices.GetAsync((Indices)version1.VersionedName,
            d => d.IgnoreUnavailable(), TestCancellationToken);
        Assert.Empty(retiredVersionAliasResponse.Indices);
    }

    [Fact]
    public async Task SchemaReindex_WhenCompatibilityRecoveryIsPending_KeepsTheSourceAndItsMarker()
    {
        // Arrange
        string name = $"schema-blocked-by-compat-{Guid.NewGuid():N}";
        var version1 = new ForcedIncompatibleVersionedEmployeeIndex(_configuration, name, 1);
        var version2 = new ForcedIncompatibleVersionedEmployeeIndex(_configuration, name, 2) { QuiesceSourceOnReindex = true };
        await using AsyncDisposableAction cleanup = new(async () =>
        {
            await version2.DeleteAsync();
            await version1.DeleteAsync();
        });
        await version1.ConfigureAsync();
        await version2.ConfigureAsync();
        var marked = await _client.Indices.UpdateAliasesAsync(r => r.Actions(
            a => a.Add(d => d.Index(version1.VersionedName).Alias(ElasticIndexCompatibilityUpgrader.OwnershipAlias).IsHidden(true))), TestCancellationToken);
        Assert.True(marked.IsValidResponse, marked.GetErrorMessage());

        // Act
        await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => version2.ReindexAsync(cancellationToken: TestCancellationToken));

        // Assert
        var source = await _client.Indices.GetAsync((Indices)name, cancellationToken: TestCancellationToken);
        var backing = Assert.Single(source.Indices);
        Assert.Equal(version1.VersionedName, backing.Key.ToString());
        Assert.True(backing.Value.Aliases.HasExactHiddenAlias(ElasticIndexCompatibilityUpgrader.OwnershipAlias));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SchemaReindex_WhenCanonicalAliasIsScoped_DoesNotBroadenTheSource(bool routed)
    {
        // Arrange
        string name = $"scoped-schema-source-{Guid.NewGuid():N}";
        string canonical = $"{name}-v1";
        string backing = CompatibilityIndexName.Create(canonical, 9);
        string destination = $"{name}-v2";
        var definition = routed ? new Alias { Routing = "tenant-a" } : new Alias
        {
            Filter = new TermQuery { Field = "tenant", Value = "tenant-a" }
        };
        var created = await _client.Indices.CreateAsync(backing,
            request => request.Aliases(a => a.Add(name, new Alias()).Add(canonical, definition)), TestCancellationToken);
        Assert.True(created.IsValidResponse, created.GetErrorMessage());
        await using AsyncDisposableAction cleanup = new(async () =>
            await _client.Indices.DeleteAsync(Indices.Index($"{backing},{destination}"), r => r.IgnoreUnavailable(), TestCancellationToken));
        var work = new ReindexWorkItem { Alias = name, OldIndex = canonical, NewIndex = destination, DeleteOld = true };

        // Act
        var reindexer = new ElasticReindexer(_client, _serializer);
        await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken));

        // Assert
        var source = await _client.Indices.GetAsync(Indices.Index(name), TestCancellationToken);
        Assert.Equal(backing, Assert.Single(source.Indices).Key.ToString());
        Assert.False((await _client.Indices.ExistsAsync(destination, TestCancellationToken)).Exists);
    }

    [Fact]
    public async Task UpgradeIndexCompatibility_WhenSchemaPromotionIsPending_KeepsTheSource()
    {
        // Arrange
        string name = $"compat-blocked-by-schema-{Guid.NewGuid():N}";
        var version1 = new ForcedIncompatibleVersionedEmployeeIndex(_configuration, name, 1);
        await using AsyncDisposableAction cleanup = new(() => version1.DeleteAsync());
        await version1.ConfigureAsync();
        RegisterCompatibilityIndex(version1);
        string source = version1.VersionedName;
        string promotionId = ReindexSafetyState.GetId("promotion", name);
        string sourceUuid = await ReindexSafetyState.ReadIndexUuidAsync(_client, source, TestCancellationToken);
        var intent = new ReindexSafetyState.Entry("promotion", source, $"{name}-v2", name, sourceUuid);
        await ReindexSafetyState.WriteAsync(_client, promotionId, intent, true, TestCancellationToken);
        await using AsyncDisposableAction markerCleanup = new(() => ReindexSafetyState.DeleteAsync(_client, promotionId, intent.OwnerToken, TestCancellationToken));

        // Act
        await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() =>
            _configuration.UpgradeIndexCompatibilityAsync([version1], cancellationToken: TestCancellationToken));
        await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() =>
            _configuration.RecoverIndexCompatibilityUpgradeAsync(version1, source, TestCancellationToken));

        // Assert
        var aliases = await _client.Indices.GetAsync((Indices)name, cancellationToken: TestCancellationToken);
        Assert.Equal(source, Assert.Single(aliases.Indices).Key.ToString());
        Assert.Equal(intent, await ReindexSafetyState.ReadAsync(_client, promotionId, TestCancellationToken));
    }
}
