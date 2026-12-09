using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Exceptions;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public partial class IndexCompatibilityTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task InspectIndexCompatibilityUpgradeAsync_WithoutWorkflowMarkers_DoesNotHideActiveTask(bool sourceExists, bool taskActive)
    {
        // Arrange
        string topology = sourceExists ? """{"employees":{"aliases":{},"settings":{}}}""" : "{}";
        string opaqueId = ElasticReindexTaskRunner.GetOpaqueId("employees", "reindexed-v9-employees");
        string tasks = taskActive ? """
            {"nodes":{"node":{"name":"node","transport_address":"localhost:9300","host":"localhost","ip":"127.0.0.1","roles":[],"attributes":{},"tasks":{
              "node:1":{"node":"node","id":1,"type":"transport","action":"indices:data/write/reindex","status":{},"start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{"X-Opaque-Id":"OPAQUE_ID"}}
            }}}}
            """.Replace("OPAQUE_ID", opaqueId, StringComparison.Ordinal) : """{"nodes":{}}""";
        var invoker = new SequenceRequestInvoker(
            new StubResponse(200, SafetyInfo, Request: "GET /"),
            new StubResponse(200, topology, Request: "GET /employees,reindexed-v9-employees,.foundatio-compatibility-upgrade"),
            new StubResponse(200, tasks, Request: "GET /_tasks"));
        using var configuration = new RequestInvokerElasticConfiguration(invoker);
        using var index = new Index<object>(configuration, "employees");
        configuration.AddIndex(index);

        // Act
        var status = await configuration.InspectIndexCompatibilityUpgradeAsync(index, "employees", TestContext.Current.CancellationToken);

        // Assert
        Assert.Equal(taskActive ? IndexCompatibilityRecoveryAction.ManualIntervention : IndexCompatibilityRecoveryAction.None, status.Action);
        Assert.Equal(taskActive ? 1 : 0, status.ActiveReindexTaskCount);
        Assert.False(status.CanRecover);
        Assert.Equal(0, invoker.RemainingResponses);
    }

    [Fact]
    public async Task GetIndexCompatibilityAsync_WithCanceledToken_ThrowsCancellationBeforeRequests()
    {
        // Arrange
        var invoker = new SequenceRequestInvoker([]);
        using var configuration = new RequestInvokerElasticConfiguration(invoker);
        using var index = new Index<object>(configuration, "employees");
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => index.GetIndexCompatibilityAsync(cancellation.Token));

        // Assert
        Assert.Empty(invoker.Requests);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RunCompatibilityReindexAsync_WithUnrecognizedActiveStatus_ConfirmsCancellation(bool terminated, bool missingTask)
    {
        // Arrange
        const string active = """{"completed":false,"task":{"node":"node","id":1,"action":"indices:data/write/reindex","status":{},"running_time_in_nanos":1,"cancellable":true,"headers":{}}}""";
        var invoker = new SequenceRequestInvoker(
            new StubResponse(200, """{"task":"node:1"}""", Request: "POST /_reindex"),
            new StubResponse(200, missingTask ? """{"completed":false}""" : active, Request: "GET /_tasks/node:1"),
            new StubResponse(200, """{"nodes":{}}""", Request: "POST /_tasks/node:1/_cancel"),
            new StubResponse(200, terminated ? active.Replace("\"completed\":false", "\"completed\":true", StringComparison.Ordinal) : active, Request: "GET /_tasks/node:1"));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), invoker));
        var runner = new ElasticReindexTaskRunner(client, TimeProvider.System);

        // Act
        var exception = await Assert.ThrowsAnyAsync<RepositoryException>(() => runner.RunCompatibilityReindexAsync(
            "employees", "reindexed-v9-employees", null, null, (_, _) => Task.CompletedTask, () => { }, CancellationToken.None));

        // Assert
        if (terminated)
            Assert.Contains("unrecognized status", exception.Message);
        else
            Assert.IsType<ElasticReindexTaskUncertainException>(exception);
        Assert.Equal(0, invoker.RemainingResponses);
        Assert.Equal(4, invoker.Requests.Count);
    }

    [Theory]
    [InlineData("{\"includes\":[\"visible\"]}", true)]
    [InlineData("{\"excludes\":[\"secret\"]}", true)]
    [InlineData("{\"includes\":[\"*\"]}", true)]
    [InlineData("{\"includes\":[],\"excludes\":[]}", false)]
    [InlineData("{}", false)]
    public async Task ValidateAsync_WithSourceFilters_RejectsPrunedMappingsBeforeMutation(string source, bool rejected)
    {
        // Arrange
        var invoker = new SequenceRequestInvoker(
            new StubResponse(404, "{}", Request: "HEAD /reindexed-v9-employees"),
            new StubResponse(200, """{"employees":{"aliases":{},"mappings":{"_source":SOURCE},"settings":{}}}""".Replace("SOURCE", source, StringComparison.Ordinal), Request: "GET /employees"),
            new StubResponse(200, """{"employees":{"settings":{}}}""", Request: "GET /employees/_settings"));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), invoker));
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, "employees");
        var compatibility = new IndexCompatibilityInfo { Name = index.Name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act & Assert
        if (rejected)
        {
            var exception = await Assert.ThrowsAsync<RepositoryException>(() => upgrader.ValidateAsync(index, compatibility, TestContext.Current.CancellationToken));
            Assert.Contains("_source", exception.Message);
        }
        else
        {
            await upgrader.ValidateAsync(index, compatibility, TestContext.Current.CancellationToken);
        }

        Assert.Equal(0, invoker.RemainingResponses);
        Assert.Equal(["HEAD /reindexed-v9-employees", "GET /employees", "GET /employees/_settings"], invoker.Requests);
    }

    [Theory]
    [InlineData(false, 255)]
    [InlineData(false, 256)]
    [InlineData(true, 255)]
    [InlineData(true, 256)]
    public async Task ValidateAsync_WithGeneratedName_EnforcesUtf8ByteLimitBeforeRequests(bool multibyte, int bytes)
    {
        // Arrange
        string name = multibyte ? new string('é', 120) + new string('a', bytes - 253) : new string('a', bytes - 13);
        Assert.Equal(bytes, Encoding.UTF8.GetByteCount($"reindexed-v9-{name}"));
        var invoker = new SequenceRequestInvoker(
            new StubResponse(404, "{}"),
            new StubResponse(200, """{"NAME":{"aliases":{},"mappings":{},"settings":{}}}""".Replace("NAME", name, StringComparison.Ordinal)),
            new StubResponse(200, """{"NAME":{"settings":{}}}""".Replace("NAME", name, StringComparison.Ordinal)));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), invoker));
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, name);
        var compatibility = new IndexCompatibilityInfo { Name = name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act & Assert
        if (bytes > 255)
        {
            var exception = await Assert.ThrowsAsync<RepositoryException>(() => upgrader.ValidateAsync(index, compatibility, TestContext.Current.CancellationToken));
            Assert.Contains("255", exception.Message);
            Assert.Empty(invoker.Requests);
        }
        else
        {
            await upgrader.ValidateAsync(index, compatibility, TestContext.Current.CancellationToken);
            Assert.Equal(3, invoker.Requests.Count);
        }
    }

    private const string SafetyInfo = """{"version":{"number":"9.0.0"}}""";
    private const string SafetySourceOnly = """{"employees":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"settings":{"index":{"uuid":"source-uuid","blocks":{"write":true}}}}}""";
    private const string SafetyMarkedTopology = """
        {"employees":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"settings":{"index":{"uuid":"source-uuid","blocks":{"write":true}}}},
         "reindexed-v9-employees":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"settings":{"index":{"uuid":"target-uuid"}}}}
        """;

    private static List<StubResponse> CreateSafetySetupResponses() =>
    [
        new(404, "{}", Request: "HEAD /reindexed-v9-employees"),
        new(200, """{"employees":{"aliases":{},"mappings":{},"settings":{"index":{"uuid":"source-uuid"}}}}""", Request: "GET /employees"),
        new(200, """{"employees":{"settings":{}}}""", Request: "GET /employees/_settings"),
        new(200, """{"acknowledged":true}""", Request: "POST /_aliases"),
        new(200, """{"acknowledged":true,"shards_acknowledged":true,"indices":[{"name":"employees","blocked":true}]}""", Request: "PUT /employees/_block/write"),
        new(200, """{"_shards":{"total":1,"successful":1,"failed":0}}""", Request: "POST /employees/_refresh"),
        new(200, """{"acknowledged":true,"shards_acknowledged":true,"index":"reindexed-v9-employees"}""", Request: "PUT /_create_from/employees/reindexed-v9-employees"),
        new(200, """{"acknowledged":true}""", Request: "POST /_aliases"),
        new(200, """{"reindexed-v9-employees":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"mappings":{},"settings":{"index":{"uuid":"target-uuid"}}}}""", Request: "GET /reindexed-v9-employees"),
        new(200, """{"reindexed-v9-employees":{"settings":{}}}""", Request: "GET /reindexed-v9-employees/_settings")
    ];

    private static StubResponse[] SafetyInspectionResponses(string topology = SafetyMarkedTopology) =>
    [
        new(200, SafetyInfo, Request: "GET /"),
        new(200, topology, Request: "GET /employees,reindexed-v9-employees,.foundatio-compatibility-upgrade"),
        new(200, """{"nodes":{}}""", Request: "GET /_tasks")
    ];

    private static List<StubResponse> CreateValidatedCopyResponses()
    {
        const string marked = """{"INDEX":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"mappings":{},"settings":{"index":{"uuid":"UUID","blocks":{"write":true}}}}}""";
        const string shards = """{"_shards":{"total":1,"successful":1,"failed":0}}""";
        const string count = """{"count":0,"_shards":{"total":1,"successful":1,"failed":0}}""";
        var responses = CreateSafetySetupResponses();
        responses.AddRange([
            new(200, """{"task":"node:1"}""", Request: "POST /_reindex"),
            new(200, """{"completed":true,"task":{"node":"node","id":1,"status":{"total":0,"created":0,"updated":0,"deleted":0,"noops":0,"version_conflicts":0}},"response":{"total":0,"created":0,"updated":0,"deleted":0,"noops":0,"version_conflicts":0,"failures":[]}}""", Request: "GET /_tasks/node:1"),
            new(200, """{"acknowledged":true,"shards_acknowledged":true,"indices":[{"name":"reindexed-v9-employees","blocked":true}]}""", Request: "PUT /reindexed-v9-employees/_block/write"),
            new(200, shards, Request: "POST /reindexed-v9-employees/_refresh"),
            new(200, count, Request: "POST /employees/_count"),
            new(200, count, Request: "POST /reindexed-v9-employees/_count"),
            new(200, """{"acknowledged":true}""", Request: "PUT /reindexed-v9-employees/_settings"),
            new(200, """{"status":"green","timed_out":false,"active_primary_shards":1,"active_shards":2}""", Request: "GET /_cluster/health/reindexed-v9-employees"),
            new(200, marked.Replace("INDEX", "reindexed-v9-employees", StringComparison.Ordinal).Replace("UUID", "target-uuid", StringComparison.Ordinal), Request: "GET /reindexed-v9-employees"),
            new(200, """{"reindexed-v9-employees":{"settings":{"index.blocks.write":"true"}}}""", Request: "GET /reindexed-v9-employees/_settings"),
            new(200, marked.Replace("INDEX", "employees", StringComparison.Ordinal).Replace("UUID", "source-uuid", StringComparison.Ordinal), Request: "GET /employees"),
            new(200, """{"employees":{"settings":{"index.blocks.write":"true"}}}""", Request: "GET /employees/_settings")
        ]);
        return responses;
    }

    [Theory]
    [InlineData("POST /_aliases", 502, false)]
    [InlineData("PUT /employees/_block/write", 503, false)]
    [InlineData("POST /_aliases", 504, true)]
    [InlineData("PUT /reindexed-v9-employees/_block/write", 502, true)]
    [InlineData("PUT /reindexed-v9-employees/_settings", 503, true)]
    public async Task UpgradeAsync_WhenFenceMutationIsAmbiguous_InspectsWithoutReplay(string mutation, int httpStatus, bool targetExists)
    {
        // Arrange
        var responses = CreateValidatedCopyResponses();
        int failedRequest = targetExists
            ? responses.FindLastIndex(response => String.Equals(response.Request, mutation, StringComparison.Ordinal))
            : responses.FindIndex(response => String.Equals(response.Request, mutation, StringComparison.Ordinal));
        Assert.True(failedRequest >= 0);
        responses.RemoveRange(failedRequest, responses.Count - failedRequest);
        responses.Add(new(httpStatus, "{}", Request: mutation));
        responses.AddRange(SafetyInspectionResponses(targetExists ? SafetyMarkedTopology : SafetySourceOnly));
        var invoker = new SequenceRequestInvoker([.. responses]);
        using var nodes = new StaticNodePool([new Uri("http://node-a:9200"), new Uri("http://node-b:9200")]);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(nodes, invoker).DisablePing().MaximumRetries(2));
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, "employees");
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        var compatibility = new IndexCompatibilityInfo { Name = index.Name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act
        var error = await Assert.ThrowsAsync<RepositoryException>(() => upgrader.UpgradeAsync(index, compatibility,
            new ConsistencyLease(), (_, _) => Task.CompletedTask, TestContext.Current.CancellationToken));

        // Assert
        Assert.Equal(responses.Select(response => response.Request), invoker.Requests);
        Assert.Contains("ManualIntervention", error.Message);
    }

    [Fact]
    public async Task UpgradeAsync_WithLostCutoverResponseAndOldTopology_DoesNotReset()
    {
        // Arrange
        var responses = CreateValidatedCopyResponses();
        responses.AddRange([
            new(500, "", new TimeoutException("Cutover response lost"), "POST /_aliases"),
            new(200, SafetyMarkedTopology, Request: "GET /employees,reindexed-v9-employees")
        ]);
        responses.AddRange(SafetyInspectionResponses());
        var invoker = new SequenceRequestInvoker([.. responses]);
        var aliasBodies = new List<string>();
        using var nodes = new StaticNodePool([new Uri("http://node-a:9200"), new Uri("http://node-b:9200")]);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(nodes, invoker)
            .DisablePing().MaximumRetries(2)
            .DisableDirectStreaming()
            .OnRequestCompleted(call =>
            {
                if (call.Uri?.AbsolutePath is "/_aliases" && call.RequestBodyInBytes is not null)
                    aliasBodies.Add(Encoding.UTF8.GetString(call.RequestBodyInBytes));
            }));
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, "employees");
        using var cache = new InMemoryCacheClient();
        var locks = new ThrottlingLockProvider(cache);
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        var compatibility = new IndexCompatibilityInfo { Name = index.Name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act: the cutover's own alias-swap response is lost, so its outcome on the wire is unknown
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => upgrader.UpgradeAsync(index, compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.True(exception.Message.Contains("ManualIntervention", StringComparison.Ordinal), exception.ToString());
        Assert.Equal(0, invoker.RemainingResponses);
        Assert.Equal(responses.Count, invoker.Requests.Count);
        Assert.Equal(3, aliasBodies.Count);
        Assert.Contains("\"remove_index\":{\"index\":\"employees\"}", aliasBodies[2]);
        Assert.Contains("\"alias\":\"employees\"", aliasBodies[2]);
        Assert.DoesNotContain("DELETE /reindexed-v9-employees", invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", invoker.Requests);
    }

    [Fact]
    public async Task UpgradeAsync_WithCanceledCutoverResponseAndOldTopology_SurfacesOperationCanceled()
    {
        // Arrange
        const string marked = """{"INDEX":{"aliases":{".foundatio-compatibility-upgrade":{"is_hidden":true}},"mappings":{},"settings":{"index":{"uuid":"UUID","blocks":{"write":true}}}}}""";
        const string shards = """{"_shards":{"total":1,"successful":1,"failed":0}}""";
        const string count = """{"count":0,"_shards":{"total":1,"successful":1,"failed":0}}""";
        var responses = CreateSafetySetupResponses();
        responses.AddRange([
            new(200, """{"task":"node:1"}""", Request: "POST /_reindex"),
            new(200, """{"completed":true,"task":{"node":"node","id":1,"status":{"total":0,"created":0,"updated":0,"deleted":0,"noops":0,"version_conflicts":0}},"response":{"total":0,"created":0,"updated":0,"deleted":0,"noops":0,"version_conflicts":0,"failures":[]}}""", Request: "GET /_tasks/node:1"),
            new(200, """{"acknowledged":true,"shards_acknowledged":true,"indices":[{"name":"reindexed-v9-employees","blocked":true}]}""", Request: "PUT /reindexed-v9-employees/_block/write"),
            new(200, shards, Request: "POST /reindexed-v9-employees/_refresh"),
            new(200, count, Request: "POST /employees/_count"),
            new(200, count, Request: "POST /reindexed-v9-employees/_count"),
            new(200, """{"acknowledged":true}""", Request: "PUT /reindexed-v9-employees/_settings"),
            new(200, """{"status":"green","timed_out":false,"active_primary_shards":1,"active_shards":2}""", Request: "GET /_cluster/health/reindexed-v9-employees"),
            new(200, marked.Replace("INDEX", "reindexed-v9-employees", StringComparison.Ordinal).Replace("UUID", "target-uuid", StringComparison.Ordinal), Request: "GET /reindexed-v9-employees"),
            new(200, """{"reindexed-v9-employees":{"settings":{"index.blocks.write":"true"}}}""", Request: "GET /reindexed-v9-employees/_settings"),
            new(200, marked.Replace("INDEX", "employees", StringComparison.Ordinal).Replace("UUID", "source-uuid", StringComparison.Ordinal), Request: "GET /employees"),
            new(200, """{"employees":{"settings":{"index.blocks.write":"true"}}}""", Request: "GET /employees/_settings"),
            new(500, "", new OperationCanceledException("Cutover was canceled"), "POST /_aliases"),
            new(200, SafetyMarkedTopology, Request: "GET /employees,reindexed-v9-employees")
        ]);
        responses.AddRange(SafetyInspectionResponses());
        var invoker = new SequenceRequestInvoker([.. responses]);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), invoker));
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, "employees");
        using var cache = new InMemoryCacheClient();
        var locks = new ThrottlingLockProvider(cache);
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        var compatibility = new IndexCompatibilityInfo { Name = index.Name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act: the cutover's alias-swap call is canceled instead of merely timing out
        var exception = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => upgrader.UpgradeAsync(index, compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.IsNotType<RepositoryException>(exception);
        Assert.Equal(0, invoker.RemainingResponses);
        Assert.Equal(responses.Count, invoker.Requests.Count);
        Assert.DoesNotContain("DELETE /reindexed-v9-employees", invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", invoker.Requests);
    }

    [Theory]
    [InlineData("refresh", 500, "internal_server_error", false)]
    [InlineData("create", 403, "security_exception", false)]
    [InlineData("copy", 400, "action_request_validation_exception", true)]
    [InlineData("copy", 403, "security_exception", true)]
    public async Task UpgradeAsync_WhenNoCopyCanBeInFlight_RestoresItsSource(string failure, int status, string type, bool targetCreated)
    {
        // Arrange
        var responses = CreateSafetySetupResponses();
        int stop = failure switch { "refresh" => 5, "create" => 6, _ => responses.Count };
        responses.RemoveRange(stop, responses.Count - stop);
        string path = failure switch { "refresh" => "POST /employees/_refresh", "create" => "PUT /_create_from/employees/reindexed-v9-employees", _ => "POST /_reindex" };
        responses.Add(new(status, System.Text.Json.JsonSerializer.Serialize(new { status, error = new { type, reason = "rejected" } }), Request: path));
        for (int i = 0; i < 2; i++)
        {
            var inspection = SafetyInspectionResponses();
            if (!targetCreated)
                inspection[1] = inspection[1] with { Content = SafetySourceOnly };
            responses.AddRange(inspection);
        }
        if (targetCreated)
        {
            responses.Add(new(200, """{"acknowledged":true}""", Request: "DELETE /reindexed-v9-employees"));
            responses.AddRange(SafetyInspectionResponses(SafetySourceOnly));
        }
        responses.Add(new(200, """{"acknowledged":true}""", Request: "PUT /employees/_settings"));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "POST /_aliases"));
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        await using var lease = await fixture.Locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act
        await Assert.ThrowsAnyAsync<RepositoryException>(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, lease, (_, _) => Task.CompletedTask, TestContext.Current.CancellationToken));

        // Assert
        Assert.Contains("PUT /employees/_settings", fixture.Invoker.Requests);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
    }

    [Theory]
    [InlineData("source")]
    [InlineData("target")]
    public async Task UpgradeAsync_WhenANameChangesGenerationsDuringReset_LeavesBothIndexesAlone(string replaced)
    {
        // Arrange
        var responses = CreateSafetySetupResponses();
        responses.AddRange(SafetyInspectionResponses());
        var changed = SafetyInspectionResponses();
        changed[1] = changed[1] with { Content = changed[1].Content.Replace(replaced + "-uuid", "recreated-uuid", StringComparison.Ordinal) };
        responses.AddRange(changed);
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        await using var lease = await fixture.Locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, lease,
            (progress, _) => progress is 10 ? Task.FromCanceled(new CancellationToken(true)) : Task.CompletedTask, TestContext.Current.CancellationToken));

        // Assert
        Assert.Equal("GET /_tasks", fixture.Invoker.Requests[^1]);
        Assert.DoesNotContain("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", fixture.Invoker.Requests);
    }

    [Fact]
    public async Task UpgradeAsync_WhenCreateFromResponseIsLost_RequiresManualIntervention()
    {
        // Arrange: the create_from call itself never gets a response, so nothing beyond the write block exists yet.
        var responses = CreateSafetySetupResponses();
        responses.RemoveRange(6, responses.Count - 6);
        responses.Add(new(500, "", new TimeoutException("Creation response lost"), "PUT /_create_from/employees/reindexed-v9-employees"));
        responses.AddRange(SafetyInspectionResponses());
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act: there is no positive evidence the target was ever created, so nothing can be safely reset.
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.IsAssignableFrom<RepositoryException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.DoesNotContain("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", fixture.Invoker.Requests);
        Assert.Contains("ManualIntervention", exception!.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UpgradeAsync_WhenCanceledBeforeTargetCreation_ResetsOnlySource(bool targetAppearsDuringRecovery)
    {
        var responses = CreateSafetySetupResponses();
        responses.RemoveRange(6, responses.Count - 6);
        for (int inspection = 0; inspection < 2; inspection++)
        {
            responses.Add(new(200, SafetyInfo, Request: "GET /"));
            responses.Add(new(200, inspection is 1 && targetAppearsDuringRecovery ? SafetyMarkedTopology : SafetySourceOnly, Request: "GET /employees,reindexed-v9-employees,.foundatio-compatibility-upgrade"));
            responses.Add(new(200, """{"nodes":{}}""", Request: "GET /_tasks"));
        }
        if (!targetAppearsDuringRecovery)
        {
            responses.Add(new(200, """{"acknowledged":true}""", Request: "PUT /employees/_settings"));
            responses.Add(new(200, """{"acknowledged":true}""", Request: "POST /_aliases"));
        }
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        await using var reindexLock = await fixture.Locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);
        using var cancellation = new CancellationTokenSource();

        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (progress, _) =>
        {
            if (progress is 5)
            {
                cancellation.Cancel();
                cancellation.Token.ThrowIfCancellationRequested();
            }

            return Task.CompletedTask;
        }, cancellation.Token));

        var canceled = Assert.IsAssignableFrom<OperationCanceledException>(exception);
        Assert.Equal(cancellation.Token, canceled.CancellationToken);
        if (targetAppearsDuringRecovery)
        {
            Assert.DoesNotContain("PUT /employees/_settings", fixture.Invoker.Requests);
            Assert.Equal("GET /_tasks", fixture.Invoker.Requests[^1]);
        }
        else
        {
            Assert.Contains("PUT /employees/_settings", fixture.Invoker.Requests);
            Assert.Equal("POST /_aliases", fixture.Invoker.Requests[^1]);
        }
        Assert.DoesNotContain(fixture.Invoker.Requests, request => request.StartsWith("DELETE", StringComparison.Ordinal)
            || request.Contains("_create_from", StringComparison.Ordinal)
            || request is "POST /_reindex");
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
    }

    [Fact]
    public async Task UpgradeAsync_WhenCanceledBeforeCopyAndResetSucceeds_SurfacesOperationCanceled()
    {
        // Arrange: the target was created successfully, but the caller cancels before the copy begins.
        var responses = CreateSafetySetupResponses();
        responses.AddRange(SafetyInspectionResponses());
        responses.AddRange(SafetyInspectionResponses());
        responses.Add(new(200, """{"acknowledged":true}""", Request: "DELETE /reindexed-v9-employees"));
        responses.AddRange(SafetyInspectionResponses(SafetySourceOnly));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "PUT /employees/_settings"));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "POST /_aliases"));
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act: a callback exception no longer aborts the upgrade (ReportProgressAsync guards observer failures),
        // so canceling at progress 10 must surface as cancellation once the reset itself succeeds.
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (progress, _) =>
        {
            if (progress is 10)
                throw new OperationCanceledException("Stop before copying");
            return Task.CompletedTask;
        }, CancellationToken.None));

        // Assert
        Assert.IsType<OperationCanceledException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.Contains("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.Contains("PUT /employees/_settings", fixture.Invoker.Requests);
    }

    [Fact]
    public async Task UpgradeAsync_WhenCanceledBeforeCopyButResetDeleteFails_PreservesArtifacts()
    {
        // Arrange: the target was created successfully, the caller cancels before the copy begins, and the
        // cleanup delete's own outcome is then lost.
        var responses = CreateSafetySetupResponses();
        responses.AddRange(SafetyInspectionResponses());
        responses.AddRange(SafetyInspectionResponses());
        responses.Add(new(500, """{"error":{"type":"master_not_discovered_exception","reason":"delete outcome unknown"},"status":500}""", Request: "DELETE /reindexed-v9-employees"));
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act: the cancellation itself would normally be safe to reset, but an uncertain delete outcome must
        // not proceed to unblock the source.
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (progress, _) =>
        {
            if (progress is 10)
                throw new OperationCanceledException("Stop before copying");
            return Task.CompletedTask;
        }, CancellationToken.None));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.Contains("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", fixture.Invoker.Requests);
        Assert.Contains("delete outcome unknown", exception!.ToString());
    }

    [Fact]
    public async Task UpgradeAsync_WhenCopyTaskHasTerminalError_ResetsAfterConfirmedFailure()
    {
        // Arrange: the reindex task itself reports a terminal error, which is unambiguous positive evidence.
        var responses = CreateSafetySetupResponses();
        responses.Add(new(200, """{"task":"node:1"}""", Request: "POST /_reindex"));
        responses.Add(new(200, """{"completed":true,"task":{"node":"node","id":1,"status":{}},"error":{"type":"search_phase_execution_exception","reason":"copy failed"}}""", Request: "GET /_tasks/node:1"));
        responses.AddRange(SafetyInspectionResponses());
        responses.AddRange(SafetyInspectionResponses());
        responses.Add(new(200, """{"acknowledged":true}""", Request: "DELETE /reindexed-v9-employees"));
        responses.AddRange(SafetyInspectionResponses(SafetySourceOnly));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "PUT /employees/_settings"));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "POST /_aliases"));
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.IsAssignableFrom<RepositoryException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.Contains("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.Contains("PUT /employees/_settings", fixture.Invoker.Requests);
    }

    [Fact]
    public async Task UpgradeAsync_WhenCopyIsCanceledAndConfirmed_ResetsCleanly()
    {
        // Arrange: the reindex task is canceled and the follow-up check confirms it actually terminated.
        const string active = """{"completed":false,"task":{"node":"node","id":1,"action":"indices:data/write/reindex","status":{},"running_time_in_nanos":1,"cancellable":true,"headers":{}}}""";
        var responses = CreateSafetySetupResponses();
        responses.Add(new(200, """{"task":"node:1"}""", Request: "POST /_reindex"));
        responses.Add(new(200, active, Request: "GET /_tasks/node:1"));
        responses.Add(new(200, """{"nodes":{}}""", Request: "POST /_tasks/node:1/_cancel"));
        responses.Add(new(200, active.Replace("\"completed\":false", "\"completed\":true", StringComparison.Ordinal), Request: "GET /_tasks/node:1"));
        responses.AddRange(SafetyInspectionResponses());
        responses.AddRange(SafetyInspectionResponses());
        responses.Add(new(200, """{"acknowledged":true}""", Request: "DELETE /reindexed-v9-employees"));
        responses.AddRange(SafetyInspectionResponses(SafetySourceOnly));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "PUT /employees/_settings"));
        responses.Add(new(200, """{"acknowledged":true}""", Request: "POST /_aliases"));
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.IsAssignableFrom<RepositoryException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.Contains("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.Contains("PUT /employees/_settings", fixture.Invoker.Requests);
    }

    [Fact]
    public async Task UpgradeAsync_WhenCopyCancellationIsUnconfirmed_RequiresManualIntervention()
    {
        // Arrange: the cancel request is sent, but the follow-up check still reports the task as active, so
        // there is no positive evidence the copy actually stopped.
        const string active = """{"completed":false,"task":{"node":"node","id":1,"action":"indices:data/write/reindex","status":{},"running_time_in_nanos":1,"cancellable":true,"headers":{}}}""";
        var responses = CreateSafetySetupResponses();
        responses.Add(new(200, """{"task":"node:1"}""", Request: "POST /_reindex"));
        responses.Add(new(200, active, Request: "GET /_tasks/node:1"));
        responses.Add(new(200, """{"nodes":{}}""", Request: "POST /_tasks/node:1/_cancel"));
        responses.Add(new(200, active, Request: "GET /_tasks/node:1"));
        responses.AddRange(SafetyInspectionResponses());
        var fixture = CreatePreCutoverFailureFixture(responses);
        using var index = fixture.Index;
        using var configuration = index.Configuration;
        var locks = fixture.Locks;
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);

        // Act
        var exception = await Record.ExceptionAsync(() => fixture.Upgrader.UpgradeAsync(index, fixture.Compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.IsAssignableFrom<RepositoryException>(exception);
        Assert.Equal(0, fixture.Invoker.RemainingResponses);
        Assert.Equal(responses.Count, fixture.Invoker.Requests.Count);
        Assert.DoesNotContain("DELETE /reindexed-v9-employees", fixture.Invoker.Requests);
        Assert.DoesNotContain("PUT /employees/_settings", fixture.Invoker.Requests);
        Assert.Contains("ManualIntervention", exception!.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UpgradeAsync_WithUncertainSubmissionAndEmptyTaskList_RetainsBothArtifacts(bool timeout)
    {
        // Arrange
        var responses = CreateSafetySetupResponses();
        responses.Add(new StubResponse(timeout ? 500 : 200, "{}", timeout ? new TimeoutException("Submission response lost") : null, "POST /_reindex"));
        responses.AddRange(SafetyInspectionResponses());
        var invoker = new SequenceRequestInvoker([.. responses]);
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost:9200")), invoker));
        using var configuration = new ElasticConfiguration();
        using var index = new Index<object>(configuration, "employees");
        using var cache = new InMemoryCacheClient();
        var locks = new ThrottlingLockProvider(cache);
        await using var reindexLock = await locks.AcquireAsync("compatibility-upgrade", cancellationToken: TestContext.Current.CancellationToken);
        var upgrader = new ElasticIndexCompatibilityUpgrader(client, TimeProvider.System);
        var compatibility = new IndexCompatibilityInfo { Name = index.Name, CreatedMajor = 8, ServerMajor = 9, ServerVersion = "9.0.0" };

        // Act: the reindex submission response is lost or times out, and no tasks are found on retry
        var exception = await Assert.ThrowsAsync<RepositoryException>(() => upgrader.UpgradeAsync(index, compatibility, reindexLock, (_, _) => Task.CompletedTask, CancellationToken.None));

        // Assert
        Assert.True(exception.Message.Contains("ManualIntervention", StringComparison.Ordinal), exception + "\n" + String.Join('\n', invoker.Requests));
        Assert.IsType<ElasticReindexTaskUncertainException>(exception.InnerException);
        Assert.Equal(0, invoker.RemainingResponses);
        Assert.Equal(14, invoker.Requests.Count);
        Assert.DoesNotContain(invoker.Requests, r => r.StartsWith("DELETE", StringComparison.Ordinal) || r.Contains("PUT /employees/_settings", StringComparison.Ordinal));
    }
}
