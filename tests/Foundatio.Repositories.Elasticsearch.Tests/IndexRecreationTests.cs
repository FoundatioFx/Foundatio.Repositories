using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Microsoft.Extensions.Logging;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class IndexRecreationTests : ElasticRepositoryTestBase
{
    private const int DocumentCount = 25;
    private readonly string _name = $"rc-{Guid.NewGuid().ToString("N")[..6]}";
    private readonly ClusterState _cluster = new();
    private readonly HttpClient _http;

    public IndexRecreationTests(ITestOutputHelper output) : base(output)
    {
        _http = new HttpClient { BaseAddress = _client.ElasticsearchClientSettings.NodePool.Nodes.First().Uri };
    }

    private string PlainName => $"{_name}-plain";
    private string VersionedName => $"{_name}-versioned-v1";

    public override async ValueTask DisposeAsync()
    {
        await _client.Indices.DeleteAsync(Indices.Parse($"{_name}*,foundatio-upgrade-{_name}*"), d => d.ExpandWildcards(ExpandWildcard.All), CancellationToken.None);
        _http.Dispose();
        await base.DisposeAsync();
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WithEveryIndexType_KeepsNamesDocumentsAndDefinitions()
    {
        // Arrange
        var utcToday = DateTime.UtcNow.Date;
        string[] names = [PlainName, VersionedName, $"{_name}-daily-v1-{utcToday:yyyy.MM.dd}", $"{_name}-monthly-v1-{utcToday:yyyy.MM}", $"{_name}-fields-v1"];
        using var configuration = CreateConfiguration();
        await configuration.ConfigureIndexesAsync(beginReindexingOutdated: false);
        await configuration.Daily.EnsureIndexAsync(utcToday);
        await configuration.Monthly.EnsureIndexAsync(utcToday);
        foreach (string name in names)
            await SeedAsync(name);

        var before = await GetIndexesAsync(names);
        await ReportAsOldAsync(names);

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        var after = await GetIndexesAsync(names);
        Assert.Equal(names.Order(), after.Keys.Order());
        Assert.All(names, name =>
        {
            Assert.NotEqual(before[name].Id, after[name].Id);
            Assert.Equal(before[name].Documents, after[name].Documents);
            Assert.Equal(before[name].Definition, after[name].Definition);
        });
        Assert.Empty(await GetCopiesAsync());
        foreach (var index in configuration.Indexes.OfType<Configuration.Index>())
            Assert.DoesNotContain(await index.GetIndexCompatibilityAsync(TestCancellationToken), i => i.RequiresReindex);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WithIndexThatDoesNotDeriveFromIndex_FinishesStoppedRun()
    {
        // Arrange
        string name = $"{_name}-decorated";
        string physicalName = $"{name}-v1";
        using var configuration = CreateConfiguration();
        configuration.AddIndex(IndexCompatibilityReaderTests.IndexDecorator.Create(new VersionedIndex<Employee>(configuration, name)));
        await configuration.ConfigureIndexesAsync(beginReindexingOutdated: false);
        await SeedAsync(physicalName);
        var before = await GetIndexesAsync(physicalName);
        await ReportAsOldAsync(physicalName);
        _cluster.OnRequest = request => request.Contains("/_clone/") ? Fault.NotSent : Fault.None;
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        _cluster.OnRequest = null;

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("/_clone/")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WithIndexNameThatNeedsEscaping_DoesNotTouchNeighbor(string? stopBefore)
    {
        // Arrange. Unescaped in a request path, the name of the index is read as the name of its neighbor.
        string name = $"{_name}%2b-v1";
        string neighborName = $"{_name}+-v1";
        using var configuration = CreateConfiguration();
        configuration.AddIndex(new VersionedIndex<Employee>(configuration, $"{_name}%2b"));
        await configuration.ConfigureIndexesAsync(beginReindexingOutdated: false);
        await SendAsync(HttpMethod.Put, Uri.EscapeDataString(neighborName));
        await SeedAsync(name);
        await SeedAsync(neighborName);
        await SendAsync(HttpMethod.Put, $"{Uri.EscapeDataString(neighborName)}/_doc/neighbor", "{}");
        var before = await GetIndexesAsync(name);
        var neighborBefore = await GetIndexesAsync(neighborName);
        await ReportAsOldAsync(name, neighborName);
        if (stopBefore is not null)
        {
            _cluster.OnRequest = request => request.Contains(stopBefore) ? Fault.ProcessKilled : Fault.None;
            await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
            Assert.Empty(await GetIndexesAsync(name));
            Assert.Equal($"foundatio-upgrade-{name}", Assert.Single(await GetCopiesAsync()));
            _cluster.OnRequest = null;
        }

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
        await AssertWritableAsync(name);
        await AssertUnchangedAndWritableAsync(neighborBefore);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenAliasStartsLikeCopy_KeepsAlias()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SendAsync(HttpMethod.Put, $"{PlainName}/_alias/foundatio-upgrade-{_name}-reader");
        await SendAsync(HttpMethod.Put, $"{PlainName}/_alias/foundatio-upgrade-{PlainName}-reader");
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_AfterwardsWithNewSchemaVersion_ReindexesAndDeletes()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Act
        using var version2 = new VersionedIndex<Employee>(configuration, configuration.Versioned.Name, 2);
        await version2.ConfigureAsync();
        await version2.ReindexAsync();

        // Assert
        Assert.Equal(2, await version2.GetCurrentVersionAsync());
        Assert.Equal(DocumentCount, (await GetIndexesAsync(version2.VersionedName))[version2.VersionedName].Documents.Count);
        Assert.Empty(await GetIndexesAsync(VersionedName));
        await version2.DeleteAsync();
        Assert.Empty(await GetIndexesAsync(version2.VersionedName));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenServerCreatedEveryIndex_ChangesNothing()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        _cluster.Requests.Clear();

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        Assert.NotEmpty(_cluster.Requests);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Theory]
    [InlineData("""{"settings":{"index.blocks.write":true}}""", "block")]
    [InlineData("""{"settings":{"index.final_pipeline":"add-timestamp"}}""", "final_pipeline")]
    [InlineData("""{"settings":{"index.lifecycle.name":"delete-after-30-days"}}""", "lifecycle")]
    [InlineData("""{"settings":{"index.mode":"logsdb"}}""", "index mode")]
    [InlineData("""{"settings":{"index.xpack.ccr.following_index":true}}""", "follows")]
    [InlineData("""{"mappings":{"_source":{"excludes":["secret"]}}}""", "_source")]
    [InlineData("""{"mappings":{"_source":{"enabled":false}}}""", "_source")]
    [InlineData("""{"settings":{"index.mapping.source.mode":"synthetic"}}""", "_source")]
    [InlineData("""{"mappings":{"properties":{"embedding":{"type":"dense_vector","dims":3}}}}""", "vector")]
    [InlineData("""{"settings":{"number_of_shards":3,"number_of_replicas":0,"index.routing.allocation.total_shards_per_node":1}}""", "_count failed")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCopyWouldDiffer_RefusesBeforeChangingAnything(string definition, string expectedReason)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SendAsync(HttpMethod.Put, $"{VersionedName}?wait_for_active_shards=0", definition);
        await ReportAsOldAsync(PlainName, VersionedName);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains(VersionedName, exception.Message);
        Assert.Contains(expectedReason, exception.Message);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenConfiguredNameStartsLikeCopy_RefusesBeforeChangingAnything()
    {
        // Arrange
        using var configuration = new TestConfiguration($"foundatio-upgrade-{_name}", _http.BaseAddress!, _cluster, Log);
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(configuration.Plain.Name);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("reserved for copies", exception.Message);
        Assert.Empty(_cluster.Requests);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenIndexIsClosed_RefusesBeforeChangingAnything()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(PlainName);
        await SendAsync(HttpMethod.Post, $"{PlainName}/_close");

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("closed", exception.Message);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Theory]
    [InlineData(true, "_unfreeze")]
    [InlineData(false, "\"total\":0")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenIndexIsFrozen_RefusesBeforeChangingAnything(bool isReportedAsFrozen, string expectedReason)
    {
        // Arrange: only Elasticsearch 7 can freeze an index. Later versions keep it, and search none of its shards.
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        var state = await SendAsync(HttpMethod.Get, PlainName);
        if (isReportedAsFrozen)
            state[PlainName]!["settings"]!["index"]!["frozen"] = "true";

        _cluster.Responses[$"GET /{PlainName}"] = state.ToJsonString();
        _cluster.Responses[$"GET /{PlainName}/_count"] = """{"count":0,"_shards":{"total":0,"successful":0,"skipped":0,"failed":0}}""";

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains(expectedReason, exception.Message);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenLaterIndexChangesDuringRun_RefusesLaterIndex()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        await ReportAsOldAsync(PlainName, VersionedName);
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith($"POST /_create_from/{PlainName}", StringComparison.Ordinal))
                Send(HttpMethod.Put, $"{VersionedName}/_settings", """{"index.final_pipeline":"add-timestamp"}""");

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains($"Cannot recreate {VersionedName}: its final_pipeline", exception.Message);
        Assert.DoesNotContain(_cluster.Requests, request => request.StartsWith($"POST /_create_from/{VersionedName}", StringComparison.Ordinal));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenDocumentCannotBeCopied_RestoresOriginal()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await SendAsync(HttpMethod.Put, PlainName, """{"mappings":{"dynamic":false}}""");
        await SeedAsync(PlainName);
        await SendAsync(HttpMethod.Put, $"{PlainName}/_mapping", """{"dynamic":"strict"}""");
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("strict_dynamic_mapping_exception", exception.Message);
        await AssertUnchangedAndWritableAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCopyingAddsMappings_RestoresOriginal()
    {
        // Arrange: Elasticsearch maps such an array as a vector, which 9.2 and later leave out of the documents that they return.
        using var configuration = CreateConfiguration();
        await SendAsync(HttpMethod.Put, PlainName, """{"mappings":{"dynamic":false}}""");
        await SendAsync(HttpMethod.Put, $"{PlainName}/_doc/1", $$"""{"scores":[{{String.Join(',', Enumerable.Repeat("0.5", 128))}}]}""");
        await SendAsync(HttpMethod.Put, $"{PlainName}/_mapping", """{"dynamic":true}""");
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("fields", exception.Message);
        await AssertUnchangedAndWritableAsync(before);
    }

    [Theory]
    [InlineData("_mapping", """{"properties":{"added":{"type":"keyword"}}}""", "\"added\"")]
    [InlineData("_settings", """{"index.max_result_window":10001}""", "10001")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenDefinitionChangesDuringCopy_KeepsOriginalWithChange(string api, string change, string expectedDefinition)
    {
        // Arrange: a write block does not stop changes to the definition.
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith($"PUT /foundatio-upgrade-{PlainName}/_block", StringComparison.Ordinal))
                Send(HttpMethod.Put, $"{PlainName}/{api}", change);

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("changed by something else", exception.Message);
        Assert.Contains(expectedDefinition, (await GetIndexesAsync(PlainName))[PlainName].Definition);
        Assert.Empty(await GetCopiesAsync());
    }

    [Theory]
    [InlineData("POST /_reindex", "id1", "version_conflict")]
    [InlineData("PUT /foundatio-upgrade-", "removed-since", "26 documents")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenReindexOfStoppedRunWritesToCopy_RestoresOriginal(string request, string id, string expectedReason)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = current =>
        {
            if (current.StartsWith(request, StringComparison.Ordinal))
                Send(HttpMethod.Put, $"foundatio-upgrade-{PlainName}/_doc/{id}?routing=company1&refresh=true", """{"name":"outdated"}""");

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains(expectedReason, exception.Message);
        await AssertUnchangedAndWritableAsync(before);
    }

    [Theory]
    [InlineData("""{"settings":{"index.final_pipeline":"add-timestamp"}}""")]
    [InlineData("""{"mappings":{"_source":{"excludes":["name"]}}}""")]
    [InlineData("""{"aliases":{"every-index":{}}}""")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenIndexTemplateChangesCopy_RestoresOriginal(string template)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        await SendAsync(HttpMethod.Put, $"_index_template/{_name}", $$"""{"index_patterns":["foundatio-upgrade-{{_name}}*"],"priority":1000,"template":{{template}}}""");

        // Act
        RepositoryException exception;
        try
        {
            exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        }
        finally
        {
            await SendAsync(HttpMethod.Delete, $"_index_template/{_name}");
        }

        // Assert
        Assert.Contains("index template", exception.Message);
        await AssertUnchangedAndWritableAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCanceledDuringCopy_RestoresOriginal()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        configuration.Plain.ReindexBatchSize = 1;
        configuration.Plain.ReindexRequestsPerSecond = 1;
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith("GET /_tasks/", StringComparison.Ordinal))
                cancellation.Cancel();

            return Fault.None;
        };

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(cancellation.Token));

        // Assert
        await AssertUnchangedAndWritableAsync(before);
        var tasks = await SendAsync(HttpMethod.Get, "_tasks?actions=indices:data/write/reindex&detailed=true&group_by=none");
        Assert.DoesNotContain(PlainName, tasks.ToJsonString());
    }

    [Theory]
    [InlineData("node_failures")]
    [InlineData("task_failures")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenTaskListIsIncomplete_KeepsCopyAndWriteBlock(string failures)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.Responses["GET /_tasks"] = $$"""{"{{failures}}":[{"reason":"Failed node"}],"tasks":[]}""";
        _cluster.OnRequest = request => request.StartsWith($"PUT /foundatio-upgrade-{PlainName}/_block", StringComparison.Ordinal) ? Fault.NotSent : Fault.None;

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains($"do not delete foundatio-upgrade-{PlainName}", exception.Message);
        Assert.Single(await GetCopiesAsync());
        Assert.DoesNotContain(_cluster.Requests, request => request.StartsWith($"PUT /{PlainName}/_settings", StringComparison.Ordinal));

        _cluster.Responses.Clear();
        _cluster.OnRequest = null;
        await RunUntilRecreatedAsync(PlainName);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenReindexCannotBeCanceled_KeepsCopy()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        configuration.Plain.ReindexBatchSize = 1;
        configuration.Plain.ReindexRequestsPerSecond = 1;
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        string? cancelRequest = null;
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith("GET /_tasks/", StringComparison.Ordinal))
                cancellation.Cancel();

            if (request.Contains("/_cancel?", StringComparison.Ordinal))
            {
                cancelRequest = request["POST /".Length..];
                _cluster.Responses[$"POST /{cancelRequest[..cancelRequest.IndexOf('?')]}"] = """{"node_failures":[{"reason":"Failed node"}],"nodes":{}}""";
            }

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(cancellation.Token));

        // Assert
        Assert.Contains("is not finished", exception.Message);
        Assert.Single(await GetCopiesAsync());
        Assert.NotNull(cancelRequest);
        await SendAsync(HttpMethod.Post, cancelRequest);
    }

    [Theory]
    [InlineData("POST /_aliases", 2)]
    [InlineData("PUT /foundatio-upgrade-", 2)]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCanceledAfterOriginalIsRemoved_FinishesIndexFirst(string request, int occurrence)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        var other = await GetIndexesAsync(VersionedName);
        await ReportAsOldAsync(PlainName, VersionedName);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        _cluster.OnRequest = current =>
        {
            if (current.StartsWith(request, StringComparison.Ordinal) && --occurrence is 0)
                cancellation.Cancel();

            return Fault.None;
        };

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(cancellation.Token));

        // Assert
        await AssertRecreatedAsync(before);
        await AssertUnchangedAndWritableAsync(other);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCopyDisappearsBeforeOriginalIsRemoved_KeepsOriginal()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith("POST /_aliases", StringComparison.Ordinal))
                Send(HttpMethod.Delete, $"foundatio-upgrade-{PlainName}");

            return Fault.None;
        };

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Equal(before[PlainName].Id, (await GetIndexesAsync(PlainName))[PlainName].Id);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenIndexIsCreatedWhileNameIsFree_KeepsCopyAndExplains()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = request =>
        {
            if (request.Contains("/_clone/", StringComparison.Ordinal))
                Send(HttpMethod.Put, PlainName);

            return Fault.None;
        };

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        _cluster.OnRequest = null;
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        string copy = Assert.Single(await GetCopiesAsync());
        Assert.Contains($"delete {PlainName}", exception.Message);
        Assert.Equal(before[PlainName].Documents, (await GetIndexesAsync(copy))[copy].Documents);

        // Following the message finishes the work.
        await SendAsync(HttpMethod.Delete, PlainName);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhileIndexIsBeingReindexed_RefusesWithoutWaiting()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await ReportAsOldAsync(VersionedName);
        await using var reindexLock = await configuration.LockProvider.AcquireAsync(ElasticReindexer.GetLockName(configuration.Versioned.Name), cancellationToken: TestCancellationToken);
        _cluster.Requests.Clear();

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("something else is reindexing or recreating them", exception.Message);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenPrivilegesAreMissing_RefusesBeforeChangingAnything()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(PlainName);
        _cluster.Responses["GET /_xpack"] = """{"features":{"security":{"enabled":true}}}""";
        _cluster.Responses["GET /_security/user/_has_privileges"] = """{"has_all_requested":false,"cluster":{"monitor":true,"cancel_task":false},"index":{"foundatio-upgrade-*":{"manage":false,"read":true}}}""";

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("cancel_task, manage on foundatio-upgrade-*", exception.Message);
        Assert.All(_cluster.Requests, request => Assert.True(IsRead(request), request));
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenRecreatedIndexIsOldAgain_RecreatesItAgain()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        var before = await GetIndexesAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenDocumentChangesDuringCopy_KeepsOriginalWithChange()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith($"PUT /foundatio-upgrade-{PlainName}/_block", StringComparison.Ordinal))
            {
                Send(HttpMethod.Put, $"{PlainName}/_settings", """{"index.blocks.write":null}""");
                Send(HttpMethod.Put, $"{PlainName}/_doc/id1?routing=company1", """{"name":"changed"}""");
                Send(HttpMethod.Put, $"{PlainName}/_settings", """{"index.blocks.write":true}""");
            }

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("changed", exception.Message);
        var original = (await GetIndexesAsync(PlainName))[PlainName];
        Assert.Equal(DocumentCount, original.Documents.Count);
        Assert.Contains(original.Documents, document => document.Contains("changed", StringComparison.Ordinal));
        Assert.Empty(await GetCopiesAsync());
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenSecondRunReplacesCopyOfFirstRun_KeepsCopyOfSecondRun()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        var secondCluster = new ClusterState { OldIndexIds = _cluster.OldIndexIds };
        using var secondConfiguration = new TestConfiguration(_name, _http.BaseAddress!, secondCluster, Log);
        secondCluster.OnRequest = request => request.Contains("/_clone/", StringComparison.Ordinal) ? Fault.ProcessKilled : Fault.None;

        // The first run is slow, so the operator thinks that it stopped, follows the message and runs again.
        _cluster.OnRequestAsync = async request =>
        {
            if (!request.StartsWith("GET /_tasks/", StringComparison.Ordinal))
                return;

            _cluster.OnRequestAsync = null;

            // Elasticsearch creates the copy again when it is deleted before the last document was written.
            await SendAsync(HttpMethod.Get, $"{request["GET /".Length..]}?wait_for_completion=true");
            await SendAsync(HttpMethod.Delete, $"foundatio-upgrade-{PlainName}");
            await SendAsync(HttpMethod.Put, $"{PlainName}/_settings", """{"index.blocks.write":null}""");
            await Assert.ThrowsAsync<RepositoryException>(() => secondConfiguration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        };

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        string copy = Assert.Single(await GetCopiesAsync());
        Assert.Equal(before[PlainName].Documents, (await GetIndexesAsync(copy))[copy].Documents);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenSecondRunIsStillCopying_KeepsCopyOfSecondRun()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequestAsync = async request =>
        {
            if (!request.StartsWith("GET /_tasks/", StringComparison.Ordinal))
                return;

            _cluster.OnRequestAsync = null;
            await SendAsync(HttpMethod.Get, $"{request["GET /".Length..]}?wait_for_completion=true");
            await SendAsync(HttpMethod.Delete, $"foundatio-upgrade-{PlainName}");
            await SendAsync(HttpMethod.Put, $"{PlainName}/_settings", """{"index.blocks.write":null}""");
            await StopRunAsync($"PUT /foundatio-upgrade-{PlainName}/_block");
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains($"do not delete foundatio-upgrade-{PlainName}", exception.Message);
        string copy = Assert.Single(await GetCopiesAsync());
        Assert.Equal(before[PlainName].Documents, (await GetIndexesAsync(copy))[copy].Documents);
        await RunUntilRecreatedAsync(PlainName);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenOriginalOfIncompleteCopyIsGone_DoesNotAskToDeleteCopy()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(PlainName);
        bool isKilled = false;
        _cluster.OnRequest = request => (isKilled |= request.StartsWith("GET /_tasks/", StringComparison.Ordinal)) ? Fault.ProcessKilled : Fault.None;
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        _cluster.OnRequest = null;
        await SendAsync(HttpMethod.Delete, PlainName);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains($"removed {PlainName}", exception.Message);
        Assert.Single(await GetCopiesAsync());
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCloneCannotBeAllocated_KeepsCopyAndExplains()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        configuration.TimeProvider = new FastTimeProvider();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        _cluster.OnRequest = request =>
        {
            if (request.Contains("/_clone/", StringComparison.Ordinal))
                Send(HttpMethod.Put, $"foundatio-upgrade-{PlainName}/_settings", """{"index.routing.allocation.enable":"none"}""");

            return Fault.None;
        };

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("_cluster/allocation/explain", exception.Message);
        string copy = Assert.Single(await GetCopiesAsync());
        Assert.Equal(before[PlainName].Documents, (await GetIndexesAsync(copy))[copy].Documents);

        // The clone has the setting of the copy.
        await SendAsync(HttpMethod.Put, $"{PlainName}/_settings", """{"index.routing.allocation.enable":null}""");
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCloneStopsRecovering_KeepsCopyAndExplains()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        configuration.TimeProvider = new FastTimeProvider();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        string copy = $"foundatio-upgrade-{PlainName}";
        const string starting = """{"status":"yellow","number_of_shards":1,"active_primary_shards":0,"initializing_shards":1}""";
        _cluster.Responses[$"GET /_cluster/health/{copy},{PlainName}"] = $$$"""{"indices":{"{{{copy}}}":{{{starting}}},"{{{PlainName}}}":{{{starting}}}}}""";
        _cluster.Responses[$"GET /{PlainName}/_recovery"] = $$$"""{"{{{PlainName}}}":{"shards":[{"id":0,"stage":"INDEX","index":{"size":{"recovered_in_bytes":1}},"translog":{"recovered":0}}]}}""";

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains("_cluster/allocation/explain", exception.Message);
        Assert.Equal(copy, Assert.Single(await GetCopiesAsync()));

        _cluster.Responses.Clear();
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenApplicationStartsAfterRunStopped_KeepsCopyAndExplains()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        var before = await GetIndexesAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);
        _cluster.OnRequest = request => request.Contains("/_clone/", StringComparison.Ordinal) ? Fault.ProcessKilled : Fault.None;
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
        _cluster.OnRequest = null;

        // Act
        await configuration.Versioned.ConfigureAsync();
        await configuration.Versioned.ReindexAsync();
        await configuration.Versioned.MaintainAsync();
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains($"delete {VersionedName}", exception.Message);
        await AssertDocumentsExistAsync(before[VersionedName]);
        await SendAsync(HttpMethod.Delete, VersionedName);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenOtherIndexIsRefused_FinishesStoppedRunFirst()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName, VersionedName);
        await StopRunAsync("/_clone/");
        await SendAsync(HttpMethod.Post, $"{VersionedName}/_close");

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains(VersionedName, exception.Message);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenIndexInUseHasOtherName_FinishesStoppedRun()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        string restored = $"{_name}-restored";
        await SendAsync(HttpMethod.Put, restored);
        await SendAsync(HttpMethod.Put, $"{restored}/_alias/{configuration.Versioned.Name}");
        await SeedAsync(restored);
        var before = await GetIndexesAsync(restored);
        await ReportAsOldAsync(restored);
        await StopRunAsync("/_clone/");

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenServerWasUpgradedAfterRunStopped_FinishesAndRecreatesAgain()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        var before = await GetIndexesAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);
        await StopRunAsync($"PUT /{VersionedName}/_settings");
        await ReportAsOldAsync(VersionedName, $"foundatio-upgrade-{VersionedName}");

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
        Assert.DoesNotContain((await GetIndexesAsync(VersionedName))[VersionedName].Id, _cluster.OldIndexIds);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenServerWasUpgradedBeforeClone_FinishesAndRecreatesAgain()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Versioned.ConfigureAsync();
        await SeedAsync(VersionedName);
        var before = await GetIndexesAsync(VersionedName);
        await ReportAsOldAsync(VersionedName);
        await StopRunAsync("/_clone/");
        await ReportAsOldAsync($"foundatio-upgrade-{VersionedName}");
        _cluster.OnRequestAsync = async request =>
        {
            if (!request.StartsWith($"PUT /{VersionedName}/_settings", StringComparison.Ordinal))
                return;

            // A clone keeps the version of its source.
            _cluster.OnRequestAsync = null;
            await ReportAsOldAsync(VersionedName);
        };

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        await AssertRecreatedAsync(before);
        Assert.DoesNotContain((await GetIndexesAsync(VersionedName))[VersionedName].Id, _cluster.OldIndexIds);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenRunStopsBeforeCloneIsChecked_LeavesCloneWriteBlocked()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        await StopRunAsync($"PUT /{PlainName}/_settings");

        // Act
        using var request = new HttpRequestMessage(HttpMethod.Delete, $"{PlainName}/_doc/id1?routing=company1");
        using var response = await _http.SendAsync(request, TestCancellationToken);
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        Assert.False(response.IsSuccessStatusCode);
        await AssertRecreatedAsync(before);
        await AssertWritableAsync(PlainName);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenApplicationChangesCheckedClone_KeepsChange()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        await StopRunAsync("POST /_aliases", 3);
        await SendAsync(HttpMethod.Delete, $"{PlainName}/_doc/id1?routing=company1&refresh=true");

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        Assert.Equal(DocumentCount - 1, (await GetIndexesAsync(PlainName))[PlainName].Documents.Count);
        Assert.Empty(await GetCopiesAsync());
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenSecondRunReplacesCloneOfFirstRun_KeepsCopy()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SeedAsync(PlainName);
        var before = await GetIndexesAsync(PlainName);
        await ReportAsOldAsync(PlainName);
        int aliasRequests = 0;
        _cluster.OnRequestAsync = async request =>
        {
            if (!request.StartsWith("POST /_aliases", StringComparison.Ordinal) || ++aliasRequests < 3)
                return;

            _cluster.OnRequestAsync = null;
            await SendAsync(HttpMethod.Delete, PlainName);
            await StopRunAsync($"PUT /{PlainName}/_settings");
        };

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Single(await GetCopiesAsync());
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);
        await AssertRecreatedAsync(before);
    }

    [Fact]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenReplicaOfCopyIsStarting_WaitsForReplica()
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await ReportAsOldAsync(PlainName);
        string path = $"/_cluster/health/{PlainName},foundatio-upgrade-{PlainName}";
        const string yellow = """{"status":"yellow","number_of_shards":1,"active_primary_shards":1,"initializing_shards":1}""";
        _cluster.Responses[$"GET {path}"] = $$$"""{"indices":{"{{{PlainName}}}":{{{yellow}}},"foundatio-upgrade-{{{PlainName}}}":{{{yellow}}}}}""";
        int healthRequests = 0;
        _cluster.OnRequest = request =>
        {
            if (request.StartsWith($"GET {path}", StringComparison.Ordinal) && ++healthRequests is 2)
                _cluster.Responses.Clear();

            return Fault.None;
        };

        // Act
        await configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken);

        // Assert
        Assert.True(healthRequests > 1);
    }

    [Theory]
    [InlineData(Fault.NotSent)]
    [InlineData(Fault.ResponseLost)]
    [InlineData(Fault.ProcessKilled)]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenAnyChangeFails_KeepsDocumentsAndCanBeRunAgain(Fault fault)
    {
        var failedChanges = new List<string>();
        string? failedChange;
        do
        {
            // Arrange
            using var configuration = CreateConfiguration();
            await configuration.Plain.ConfigureAsync();
            await SeedAsync(PlainName);
            var before = await GetIndexesAsync(PlainName);
            await ReportAsOldAsync(PlainName);

            int changes = 0;
            failedChange = null;
            _cluster.OnRequest = request =>
            {
                if (fault is Fault.ProcessKilled && failedChange is not null)
                    return fault;

                if (IsRead(request) || changes++ != failedChanges.Count)
                    return Fault.None;

                failedChange = request;
                return fault;
            };

            // Act
            var exception = await Record.ExceptionAsync(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
            _cluster.OnRequest = null;
            _logger.LogInformation("{Fault} at {Request}: {Message}", fault, failedChange, exception?.Message);

            // Assert
            Assert.Equal(failedChange is null, exception is null);
            await AssertDocumentsExistAsync(before[PlainName]);
            if (!(await GetIndexesAsync(PlainName)).ContainsKey(PlainName))
                Assert.Contains($"do not delete foundatio-upgrade-{PlainName}", exception?.Message);

            await RunUntilRecreatedAsync(PlainName);
            await AssertRecreatedAsync(before);
            await SendAsync(HttpMethod.Delete, PlainName);

            if (failedChange is not null)
                failedChanges.Add(failedChange);
        } while (failedChange is not null);

        string[] expectedChanges = ["_create_from", "_aliases", "_block", "_refresh", "_reindex", "_block", "_aliases", "_clone", "_settings", "_aliases"];
        Assert.Equal(expectedChanges.Length, failedChanges.Count);
        Assert.All(expectedChanges.Zip(failedChanges), change => Assert.Contains(change.First, change.Second));
    }

    /// <summary>
    /// Elasticsearch has a GET and a POST request that check privileges, and neither changes anything.
    /// </summary>
    private static bool IsRead(string request) => request.StartsWith("GET ", StringComparison.Ordinal) || request is "POST /_security/user/_has_privileges";

    /// <summary>
    /// Runs in a process that is killed right before it sends a request.
    /// </summary>
    private async Task StopRunAsync(string request, int occurrence = 1)
    {
        var cluster = new ClusterState { OldIndexIds = _cluster.OldIndexIds };
        cluster.OnRequest = current => occurrence <= 0 || (current.Contains(request, StringComparison.Ordinal) && --occurrence is 0) ? Fault.ProcessKilled : Fault.None;
        using var configuration = new TestConfiguration(_name, _http.BaseAddress!, cluster, Log);
        await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
    }

    /// <summary>
    /// Runs again and does what the message asks for, as an operator would.
    /// </summary>
    private async Task RunUntilRecreatedAsync(string name)
    {
        for (int attempt = 0; attempt < 3; attempt++)
        {
            using var configuration = CreateConfiguration();
            var exception = await Record.ExceptionAsync(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));
            if (exception is null)
                return;

            _logger.LogInformation("Attempt {Attempt}: {Message}", attempt, exception.Message);
            Assert.IsType<RepositoryException>(exception);
            string copy = $"foundatio-upgrade-{name}";
            Assert.Contains($", delete {copy}, remove the write block from {name} and run this again", exception.Message);
            await SendAsync(HttpMethod.Delete, copy);
            await SendAsync(HttpMethod.Put, $"{name}/_settings", """{"index.blocks.write":null}""");
        }

        Assert.Fail($"{name} was not recreated by running again.");
    }

    private async Task AssertDocumentsExistAsync(IndexSnapshot original)
    {
        var indexes = (await GetIndexesAsync(original.Name)).Values.Concat((await GetIndexesAsync($"foundatio-upgrade-{original.Name}")).Values).ToList();
        Assert.Contains(indexes, index => index.Documents.SetEquals(original.Documents));
    }

    private async Task AssertRecreatedAsync(Dictionary<string, IndexSnapshot> before)
    {
        var after = await GetIndexesAsync([.. before.Keys]);
        Assert.All(before.Values, original =>
        {
            Assert.NotEqual(original.Id, after[original.Name].Id);
            Assert.Equal(original.Documents, after[original.Name].Documents);
            Assert.Equal(original.Definition, after[original.Name].Definition);
        });
        Assert.Empty(await GetCopiesAsync());
    }

    private async Task AssertUnchangedAndWritableAsync(Dictionary<string, IndexSnapshot> before)
    {
        var after = await GetIndexesAsync([.. before.Keys]);
        Assert.All(before.Values, original =>
        {
            Assert.Equal(original.Id, after[original.Name].Id);
            Assert.Equal(original.Documents, after[original.Name].Documents);
            Assert.Equal(original.Definition, after[original.Name].Definition);
        });
        Assert.Empty(await GetCopiesAsync());
        await AssertWritableAsync([.. before.Keys]);
    }

    private async Task AssertWritableAsync(params string[] names)
    {
        foreach (string name in names)
            await SendAsync(HttpMethod.Put, $"{Uri.EscapeDataString(name)}/_doc/writable", "{}");
    }

    private TestConfiguration CreateConfiguration() => new(_name, _http.BaseAddress!, _cluster, Log);

    /// <summary>
    /// Adds routed documents, some of them not refreshed, and an alias that the library doesn't know.
    /// </summary>
    private async Task SeedAsync(string name)
    {
        await SendAsync(HttpMethod.Put, $"{Uri.EscapeDataString(name)}/_settings", """{"index.refresh_interval":"-1"}""");
        await SendAsync(HttpMethod.Post, "_aliases", new JsonObject
        {
            ["actions"] = new JsonArray(JsonNode.Parse($$$"""{"add":{"index":"{{{name}}}","alias":"{{{name}}}-young","filter":{ "range": { "age": { "lt": 10 } } },"index_routing":"1","search_routing":"1,2","is_hidden":true,"is_write_index":true}}"""))
        }.ToJsonString());

        var bulk = new StringBuilder();
        for (int i = 0; i < DocumentCount; i++)
        {
            bulk.Append(new JsonObject { ["index"] = new JsonObject { ["_id"] = $"id{i}", ["routing"] = $"company{i % 3}" } }.ToJsonString()).Append('\n');
            bulk.Append(new JsonObject { ["name"] = $"name{i}", ["age"] = i }.ToJsonString()).Append('\n');
        }

        var response = await SendAsync(HttpMethod.Post, $"{Uri.EscapeDataString(name)}/_bulk", bulk.ToString());
        Assert.False(response["errors"]!.GetValue<bool>());
    }

    /// <summary>
    /// A cluster cannot create an index with an older version, so the responses that the library sees are changed instead.
    /// </summary>
    private async Task ReportAsOldAsync(params string[] names)
    {
        var indexes = await SendAsync(HttpMethod.Get, String.Join(",", names.Select(Uri.EscapeDataString)));
        foreach (string name in names)
            _cluster.OldIndexIds.Add(indexes[name]!["settings"]!["index"]!["uuid"]!.GetValue<string>());

        _cluster.Requests.Clear();
    }

    private async Task<Dictionary<string, IndexSnapshot>> GetIndexesAsync(params string[] names)
    {
        var results = new Dictionary<string, IndexSnapshot>();
        string target = String.Join(",", names.Select(Uri.EscapeDataString));
        var indexes = (await SendAsync(HttpMethod.Get, $"{target}?ignore_unavailable=true&expand_wildcards=all")).AsObject();
        if (indexes.Count is 0)
            return results;

        foreach (var (name, state) in indexes)
        {
            var settings = state!["settings"]!["index"]!.AsObject();
            string id = settings["uuid"]!.GetValue<string>();
            foreach (string perIndex in new[] { "uuid", "version", "creation_date", "provided_name", "blocks", "verified_read_only", "resize", "routing_partition_size" })
                settings.Remove(perIndex);

            // Elasticsearch removes this from a clone shortly after its shards start.
            settings["routing"]?["allocation"]?.AsObject().Remove("initial_recovery");

            await SendAsync(HttpMethod.Post, $"{Uri.EscapeDataString(name)}/_refresh");
            var hits = (await SendAsync(HttpMethod.Get, $"{Uri.EscapeDataString(name)}/_search?size=1000"))["hits"]!["hits"]!.AsArray();
            var documents = new SortedSet<string>(hits.Select(h => $"{h!["_id"]} {h["_routing"]} {h["_source"]!.ToJsonString()}"), StringComparer.Ordinal);
            string definition = String.Join('\n', Sort(state["aliases"])?.ToJsonString(), Sort(state["mappings"])?.ToJsonString(), Sort(settings)?.ToJsonString());
            results.Add(name, new IndexSnapshot(name, id, definition, documents));
        }

        return results;
    }

    private static JsonNode? Sort(JsonNode? node) => node is JsonObject values
        ? new JsonObject(values.OrderBy(v => v.Key, StringComparer.Ordinal).Select(v => KeyValuePair.Create(v.Key, Sort(v.Value))))
        : node?.DeepClone();

    private async Task<string[]> GetCopiesAsync()
    {
        var copies = await SendAsync(HttpMethod.Get, $"foundatio-upgrade-{_name}*?expand_wildcards=all");
        return copies.AsObject().Select(i => i.Key).Where(name => name.StartsWith("foundatio-upgrade-", StringComparison.Ordinal)).ToArray();
    }

    private async Task<JsonNode> SendAsync(HttpMethod method, string path, string? body = null)
    {
        using var request = new HttpRequestMessage(method, path);
        if (body is not null)
            request.Content = new StringContent(body, Encoding.UTF8, path.EndsWith("_bulk", StringComparison.Ordinal) ? "application/x-ndjson" : "application/json");

        using var response = await _http.SendAsync(request, TestCancellationToken);
        string content = await response.Content.ReadAsStringAsync(TestCancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"{method} {path}: {content}");
        return JsonNode.Parse(content)!;
    }

    /// <summary>
    /// Changes the cluster while a request of the library is on its way.
    /// </summary>
    private void Send(HttpMethod method, string path, string? body = null)
    {
        using var request = new HttpRequestMessage(method, path);
        if (body is not null)
            request.Content = new StringContent(body, Encoding.UTF8, "application/json");

        using var response = _http.Send(request, TestCancellationToken);
        response.EnsureSuccessStatusCode();
    }

    private sealed record IndexSnapshot(string Name, string Id, string Definition, SortedSet<string> Documents);

    public enum Fault
    {
        None,
        NotSent,
        ResponseLost,
        ProcessKilled
    }

    private sealed class ClusterState
    {
        public HashSet<string> OldIndexIds { get; init; } = [];
        public List<string> Requests { get; } = [];
        public Dictionary<string, string> Responses { get; } = [];
        public Func<string, Fault>? OnRequest { get; set; }
        public Func<string, Task>? OnRequestAsync { get; set; }
    }

    /// <summary>
    /// Makes minutes pass in seconds.
    /// </summary>
    private sealed class FastTimeProvider : TimeProvider
    {
        private const int Speed = 200;

        public override long GetTimestamp() => base.GetTimestamp() * Speed;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => base.CreateTimer(callback, state, dueTime / Speed, period);
    }

    private sealed class TestConfiguration : ElasticConfiguration
    {
        private readonly Uri _uri;
        private readonly ClusterState _cluster;

        public TestConfiguration(string name, Uri uri, ClusterState cluster, ILoggerFactory loggerFactory) : base(loggerFactory: loggerFactory)
        {
            _uri = uri;
            _cluster = cluster;
            AddIndex(Plain = new Index<Employee>(this, $"{name}-plain"));
            AddIndex(Versioned = new VersionedIndex<Employee>(this, $"{name}-versioned"));
            AddIndex(Daily = new DailyIndex<Employee>(this, $"{name}-daily"));
            AddIndex(Monthly = new MonthlyIndex<Employee>(this, $"{name}-monthly"));
            AddCustomFieldIndex($"{name}-fields");
        }

        public Index<Employee> Plain { get; }
        public VersionedIndex<Employee> Versioned { get; }
        public DailyIndex<Employee> Daily { get; }
        public MonthlyIndex<Employee> Monthly { get; }

        protected override ElasticsearchClient CreateElasticClient()
        {
            var invoker = new HttpRequestInvoker((inner, _) => new ClusterHandler(inner, _cluster));
            return new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(_uri), invoker));
        }
    }

    private sealed class ClusterHandler(HttpMessageHandler inner, ClusterState cluster) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string description = $"{request.Method} {request.RequestUri!.PathAndQuery}";
            cluster.Requests.Add(description);
            var fault = cluster.OnRequest?.Invoke(description) ?? Fault.None;
            if (fault is Fault.NotSent or Fault.ProcessKilled)
                throw new HttpRequestException("The request was not sent.");

            if (cluster.OnRequestAsync is not null)
                await cluster.OnRequestAsync(description);

            HttpResponseMessage response;
            if (cluster.Responses.TryGetValue($"{request.Method} {request.RequestUri.AbsolutePath}", out string? content))
            {
                response = new HttpResponseMessage { RequestMessage = request, Content = new StringContent(content, Encoding.UTF8, "application/json") };
                response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            }
            else
            {
                response = await base.SendAsync(request, cancellationToken);
            }

            if (fault is Fault.ResponseLost)
                throw new HttpRequestException("The response was lost.");

            if (request.Method == HttpMethod.Get && response.IsSuccessStatusCode)
                await ReportOldIndexesAsync(response, cancellationToken);

            return response;
        }

        private async Task ReportOldIndexesAsync(HttpResponseMessage response, CancellationToken cancellationToken)
        {
            if (JsonNode.Parse(await response.Content.ReadAsStringAsync(cancellationToken)) is not JsonObject body)
                return;

            foreach (var settings in body.Select(p => (p.Value as JsonObject)?["settings"]?["index"]).OfType<JsonObject>())
            {
                if (cluster.OldIndexIds.Contains(settings["uuid"]!.GetValue<string>()))
                    settings["version"]!["created"] = (Int32.Parse(settings["version"]!["created"]!.GetValue<string>()) - 1_000_000).ToString();
            }

            var contentType = response.Content.Headers.ContentType;
            response.Content = new StringContent(body.ToJsonString());
            response.Content.Headers.ContentType = contentType;
        }
    }
}
