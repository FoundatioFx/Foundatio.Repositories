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
        var today = DateTime.UtcNow.Date;
        string[] names = [PlainName, VersionedName, $"{_name}-daily-v1-{today:yyyy.MM.dd}", $"{_name}-monthly-v1-{today:yyyy.MM}", $"{_name}-fields-v1"];
        using var configuration = CreateConfiguration();
        await configuration.ConfigureIndexesAsync(beginReindexingOutdated: false);
        await configuration.Daily.EnsureIndexAsync(today);
        await configuration.Monthly.EnsureIndexAsync(today);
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
        foreach (var index in configuration.Indexes.OfType<IIndexCompatibility>())
            Assert.DoesNotContain(await index.GetIndexCompatibilityAsync(TestCancellationToken), i => i.RequiresReindex);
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
        Assert.All(_cluster.Requests, request => Assert.StartsWith("GET ", request));
    }

    [Theory]
    [InlineData("""{"settings":{"index.blocks.write":true}}""", "block")]
    [InlineData("""{"settings":{"index.final_pipeline":"add-timestamp"}}""", "final_pipeline")]
    [InlineData("""{"settings":{"index.lifecycle.name":"delete-after-30-days"}}""", "lifecycle")]
    [InlineData("""{"mappings":{"_source":{"excludes":["secret"]}}}""", "_source")]
    public async Task RecreateIndexesForMajorUpgradeAsync_WhenCopyWouldDiffer_RefusesBeforeChangingAnything(string definition, string expectedReason)
    {
        // Arrange
        using var configuration = CreateConfiguration();
        await configuration.Plain.ConfigureAsync();
        await SendAsync(HttpMethod.Put, VersionedName, definition);
        await ReportAsOldAsync(PlainName, VersionedName);

        // Act
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => configuration.RecreateIndexesForMajorUpgradeAsync(TestCancellationToken));

        // Assert
        Assert.Contains(VersionedName, exception.Message);
        Assert.Contains(expectedReason, exception.Message);
        Assert.All(_cluster.Requests, request => Assert.StartsWith("GET ", request));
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
        Assert.All(_cluster.Requests, request => Assert.StartsWith("GET ", request));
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
                _http.Send(new HttpRequestMessage(HttpMethod.Delete, $"foundatio-upgrade-{PlainName}"), TestCancellationToken).EnsureSuccessStatusCode();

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
                _http.Send(new HttpRequestMessage(HttpMethod.Put, PlainName), TestCancellationToken).EnsureSuccessStatusCode();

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

                if (request.StartsWith("GET ", StringComparison.Ordinal) || changes++ != failedChanges.Count)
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
            await RunUntilRecreatedAsync(PlainName);
            await AssertRecreatedAsync(before);
            await SendAsync(HttpMethod.Delete, PlainName);

            if (failedChange is not null)
                failedChanges.Add(failedChange);
        } while (failedChange is not null);

        string[] expectedChanges = ["_create_from", "_block", "_refresh", "_reindex", "_block", "_aliases", "_clone", "_aliases"];
        Assert.Equal(expectedChanges.Length, failedChanges.Count);
        Assert.All(expectedChanges.Zip(failedChanges), change => Assert.Contains(change.First, change.Second));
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
            if (exception.Message.Contains($"delete {copy}", StringComparison.Ordinal))
                await SendAsync(HttpMethod.Delete, copy);

            Assert.Contains($"remove the write block from {name}", exception.Message);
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
        foreach (string name in before.Keys)
            await SendAsync(HttpMethod.Put, $"{name}/_settings", """{"index.max_result_window":10001}""");
    }

    private TestConfiguration CreateConfiguration() => new(_name, _http.BaseAddress!, _cluster, Log);

    /// <summary>
    /// Adds routed documents, some of them not refreshed, and an alias that the library doesn't know.
    /// </summary>
    private async Task SeedAsync(string name)
    {
        await SendAsync(HttpMethod.Put, $"{name}/_settings", """{"index.refresh_interval":"-1"}""");
        await SendAsync(HttpMethod.Post, "_aliases", new JsonObject
        {
            ["actions"] = new JsonArray(JsonNode.Parse($$$"""{"add":{"index":"{{{name}}}","alias":"{{{name}}}-young","filter":{ "range": { "age": { "lt": 10 } } },"index_routing":"1","search_routing":"1,2","is_hidden":true}}"""))
        }.ToJsonString());

        var bulk = new StringBuilder();
        for (int i = 0; i < DocumentCount; i++)
        {
            bulk.Append(new JsonObject { ["index"] = new JsonObject { ["_id"] = $"id{i}", ["routing"] = $"company{i % 3}" } }.ToJsonString()).Append('\n');
            bulk.Append(new JsonObject { ["name"] = $"name{i}", ["age"] = i }.ToJsonString()).Append('\n');
        }

        var response = await SendAsync(HttpMethod.Post, $"{name}/_bulk", bulk.ToString());
        Assert.False(response["errors"]!.GetValue<bool>());
    }

    /// <summary>
    /// A cluster cannot create an index with an older version, so the responses that the library sees are changed instead.
    /// </summary>
    private async Task ReportAsOldAsync(params string[] names)
    {
        foreach (var index in (await GetIndexesAsync(names)).Values)
            _cluster.OldIndexIds.Add(index.Id);

        _cluster.Requests.Clear();
    }

    private async Task<Dictionary<string, IndexSnapshot>> GetIndexesAsync(params string[] names)
    {
        var results = new Dictionary<string, IndexSnapshot>();
        string target = String.Join(",", names);
        var indexes = (await SendAsync(HttpMethod.Get, $"{target}?ignore_unavailable=true&expand_wildcards=all")).AsObject();
        if (indexes.Count is 0)
            return results;

        foreach (var (name, state) in indexes)
        {
            var settings = state!["settings"]!["index"]!.AsObject();
            string id = settings["uuid"]!.GetValue<string>();
            foreach (string perIndex in new[] { "uuid", "version", "creation_date", "provided_name", "blocks", "verified_read_only", "resize", "routing_partition_size", "max_result_window" })
                settings.Remove(perIndex);

            await SendAsync(HttpMethod.Post, $"{name}/_refresh");
            var hits = (await SendAsync(HttpMethod.Get, $"{name}/_search?size=1000"))["hits"]!["hits"]!.AsArray();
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
        return copies.AsObject().Select(i => i.Key).ToArray();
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
        public HashSet<string> OldIndexIds { get; } = [];
        public List<string> Requests { get; } = [];
        public Func<string, Fault>? OnRequest { get; set; }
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

            var response = await base.SendAsync(request, cancellationToken);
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
                    settings["version"]!["created"] = "8537000";
            }

            var contentType = response.Content.Headers.ContentType;
            response.Content = new StringContent(body.ToJsonString());
            response.Content.Headers.ContentType = contentType;
        }
    }
}
