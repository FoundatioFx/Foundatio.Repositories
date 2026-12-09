using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Xunit;
using HttpMethod = Elastic.Transport.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ReindexRecoveryTests(ITestOutputHelper output) : ElasticRepositoryTestBase(output)
{
    [Theory]
    [InlineData("noop")]
    [InlineData("delete")]
    public Task QuiescedScript_RebuildsFinalMembershipAfterHardDeletesAndConditionalDrops(string operation)
        => WithIndexesAsync(async work =>
        {
            foreach (string id in new[] { "drop", "remove", "keep" })
                await PutDocumentAsync(work.OldIndex, id);
            work = work with { Script = $"if (ctx._source.isDeleted) {{ ctx.op = '{operation}'; }}" };
            bool changed = false;
            await Reindexer().ReindexAsync(work, async (progress, _) =>
            {
                if (progress is 91 && !changed)
                {
                    changed = true;
                    await PutDocumentAsync(work.OldIndex, "drop", true);
                    await SendAsync(HttpMethod.DELETE, $"/{work.OldIndex}/_doc/remove?refresh=true");
                }
            }, TestCancellationToken);

            Assert.True(changed);
            Assert.Equal(["keep"], await IdsAsync(work.NewIndex));
            Assert.True(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
        });

    [Fact]
    public Task QuiescedCopy_CarriesSoftDeleteWithoutTimestampAdvance_AndBlocksOnlyAfterFirstPass()
        => WithIndexesAsync(async work =>
        {
            await PutDocumentAsync(work.OldIndex, "existing");
            bool firstPassWritable = false;
            bool secondPassBlocked = false;
            await Reindexer().ReindexAsync(work, async (progress, message) =>
            {
                if (progress is 91 && !firstPassWritable)
                {
                    // All writes retain the old updatedUtc value: timestamp-based catch-up cannot see this.
                    await PutDocumentAsync(work.OldIndex, "existing", true);
                    await PutDocumentAsync(work.OldIndex, "late");
                    firstPassWritable = true;
                }
                if (message?.StartsWith("Blocked writes to", StringComparison.Ordinal) is true)
                {
                    var response = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                        $"/{work.OldIndex}/_doc/rejected", PostData.String("{}"), TestCancellationToken);
                    Assert.Equal(403, response.ApiCallDetails.HttpStatusCode);
                    secondPassBlocked = true;
                }
            }, TestCancellationToken);

            Assert.True(firstPassWritable);
            Assert.True(secondPassBlocked);
            Assert.Equal(["existing", "late"], await IdsAsync(work.NewIndex));
            var existing = await SendAsync(HttpMethod.GET, $"/{work.NewIndex}/_doc/existing");
            Assert.True(existing.GetProperty("_source").GetProperty("isDeleted").GetBoolean());
            await PutDocumentAsync(work.Alias, "after-cutover");
            Assert.Equal(["after-cutover", "existing", "late"], await IdsAsync(work.NewIndex));
        });

    [Fact]
    public Task QuiescedDeleteReconciliation_PreservesRoutedDocuments()
        => WithIndexesAsync(async work =>
        {
            for (int i = 0; i < 16; i++)
                await PutDocumentAsync(work.OldIndex, $"keep-{i:D2}", routing: $"tenant-{i}");
            await PutDocumentAsync(work.OldIndex, "remove", routing: "tenant-delete");
            bool changed = false;
            await Reindexer().ReindexAsync(work, async (progress, _) =>
            {
                if (progress is 91 && !changed)
                {
                    changed = true;
                    await SendAsync(HttpMethod.DELETE, $"/{work.OldIndex}/_doc/remove?routing=tenant-delete&refresh=true");
                }
            }, TestCancellationToken);

            Assert.Equal(Enumerable.Range(0, 16).Select(i => $"keep-{i:D2}"), await IdsAsync(work.NewIndex));
            for (int i = 0; i < 16; i++)
            {
                var result = await SendAsync(HttpMethod.GET, $"/{work.NewIndex}/_doc/keep-{i:D2}?routing=tenant-{i}");
                Assert.True(result.GetProperty("found").GetBoolean());
                Assert.Equal($"tenant-{i}", result.GetProperty("_routing").GetString());
            }
        });

    [Fact]
    public Task DefaultCopy_CancellationAfterPromotionFinishesRequiredCatchUp()
        => WithIndexesAsync(async work =>
        {
            work = work with { QuiesceSource = false, TimestampField = "updatedUtc" };
            await PutDocumentAsync(work.OldIndex, "existing");
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
            bool added = false;
            await Reindexer().ReindexAsync(work, async (progress, _) =>
            {
                if (progress is 91 && !added)
                {
                    added = true;
                    await SendAsync(HttpMethod.PUT, $"/{work.OldIndex}/_doc/late?refresh=true",
                        new { id = "late", isDeleted = false, updatedUtc = DateTime.UtcNow });
                }
                if (progress is 92)
                    cancellation.Cancel();
            }, cancellation.Token);

            Assert.True(cancellation.IsCancellationRequested);
            Assert.Equal(["existing", "late"], await IdsAsync(work.NewIndex));
            Assert.True(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
        });

    [Fact]
    public Task ObjectIdGuard_ExaminesChangesBeyondTheFirstPage()
        => WithIndexesAsync(async work =>
        {
            work = work with { QuiesceSource = false };
            string oldId = ObjectId.GenerateNewId(DateTime.UtcNow.AddYears(-1)).ToString();
            await PutDocumentAsync(work.OldIndex, oldId);
            bool changed = false;
            int pages = 0;
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => Reindexer().ReindexAsync(work, async (progress, message) =>
            {
                if (message?.StartsWith("Checking changes on source shard", StringComparison.Ordinal) is true)
                    pages++;
                if (progress is 91 && !changed)
                {
                    changed = true;
                    var bulk = new StringBuilder();
                    for (int i = 0; i < 1001; i++)
                    {
                        string id = ObjectId.GenerateNewId().ToString();
                        bulk.Append(JsonSerializer.Serialize(new { index = new { _index = work.OldIndex, _id = id } })).Append('\n');
                        bulk.Append(JsonSerializer.Serialize(new { id, isDeleted = false })).Append('\n');
                    }
                    var response = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.POST, "/_bulk",
                        PostData.String(bulk.ToString()), TestCancellationToken);
                    using var body = ReindexResponse.Parse(response, "Seeding changed IDs", TestCancellationToken);
                    Assert.False(body.RootElement.GetProperty("errors").GetBoolean());
                    // The updated older ID is appended after the 1,001 reachable creations in _doc order.
                    await PutDocumentAsync(work.OldIndex, oldId, true);
                }
            }, TestCancellationToken));
            Assert.True(pages >= 2);
            var alias = await SendAsync(HttpMethod.GET, $"/{work.OldIndex}/_alias/{work.Alias}");
            Assert.True(alias.TryGetProperty(work.OldIndex, out _));
        }, shards: 1);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ObjectIdGuard_RefusesPromotionWhenCheckpointChangesIncludeAHardDelete(bool alsoInserts)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            work = work with { QuiesceSource = false, DeleteOld = true };
            string oldId = ObjectId.GenerateNewId(DateTime.UtcNow.AddYears(-1)).ToString();
            await PutDocumentAsync(work.OldIndex, oldId);
            bool changed = false;

            // Act
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => Reindexer().ReindexAsync(work, async (percent, _) =>
            {
                if (percent is not 91 || changed)
                    return;

                changed = true;
                await SendAsync(HttpMethod.DELETE, $"/{work.Alias}/_doc/{oldId}?refresh=true");
                if (alsoInserts)
                    await PutDocumentAsync(work.Alias, ObjectId.GenerateNewId().ToString());
            }, TestCancellationToken));

            // Assert
            var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
            Assert.True(aliases.TryGetProperty(work.OldIndex, out _));
            Assert.False(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
        }, shards: 1);

    [Fact]
    public Task DefaultCutover_WhenSourceChangesAfterCheckpoint_KeepsSourceWithoutCompletion()
        => WithIndexesAsync(async work =>
        {
            // Arrange
            work = work with { QuiesceSource = false, DeleteOld = true };
            await PutDocumentAsync(work.OldIndex, "before");
            bool written = false;

            // Act
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => Reindexer().ReindexAsync(work, async (percent, _) =>
            {
                if (percent is 92 && !written)
                {
                    written = true;
                    await PutDocumentAsync(work.OldIndex, "in-flight");
                }
            }, TestCancellationToken));

            // Assert
            Assert.Equal(["before", "in-flight"], await IdsAsync(work.OldIndex));
            Assert.False(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
        });

    [Fact]
    public Task ConfirmedOrphanBlock_IsRecoveredByTheSameMigration()
        => WithIndexesAsync(async work =>
        {
            // Deliberately leave the first handle undisposed, representing a process that terminated.
            await IndexWriteBlock.ApplyAsync(_client, work, _logger, TestCancellationToken);
            string id = ReindexSafetyState.GetId("block", work.OldIndex);
            Assert.NotNull(await ReindexSafetyState.ReadAsync(_client, id, TestCancellationToken));

            await IndexWriteBlock.RecoverAsync(_client, work, _logger, TestCancellationToken);

            Assert.Null(await ReindexSafetyState.ReadAsync(_client, id, TestCancellationToken));
            await PutDocumentAsync(work.OldIndex, "recovered");
        });

    [Theory]
    [InlineData(false, true, false, HttpStatusCode.ServiceUnavailable)]
    [InlineData(true, true, false, HttpStatusCode.ServiceUnavailable)]
    [InlineData(false, true, true, HttpStatusCode.ServiceUnavailable)]
    [InlineData(false, false, false, HttpStatusCode.ServiceUnavailable)]
    [InlineData(false, true, false, HttpStatusCode.OK)]
    public Task ReindexCutover_WhenAcknowledgementIsUncertain_PreservesRecoveryFence(bool applied, bool quiesce, bool operatorBlock, HttpStatusCode status)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            work = work with { DeleteOld = true, QuiesceSource = quiesce, TimestampField = "updatedUtc" };
            await PutDocumentAsync(work.OldIndex, "existing");
            if (operatorBlock)
                await SendAsync(HttpMethod.PUT, $"/{work.OldIndex}/_block/write");
            var node = Assert.Single(_client.Transport.Configuration.NodePool.Nodes).Uri;
            int dispatches = 0;
            using var invoker = new HttpRequestInvoker((inner, _) => new CutoverHandler(inner, async (request, send, token) =>
            {
                if (request.Method != System.Net.Http.HttpMethod.Post || !String.Equals(request.RequestUri?.AbsolutePath, "/_aliases", StringComparison.Ordinal))
                    return await send(request, token);

                Interlocked.Increment(ref dispatches);
                if (applied)
                {
                    using var response = await send(request, token);
                }
                string body = status is HttpStatusCode.OK ? """{"acknowledged":true,"errors":true}""" : "{}";
                var lost = new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
                lost.Headers.Add("X-Elastic-Product", "Elasticsearch");
                return lost;
            }));
            var settings = new ElasticsearchClientSettings(new StaticNodePool([node, new UriBuilder(node) { Host = "localhost" }.Uri]), invoker)
                .DisablePing().MaximumRetries(1);
            var reindexer = new ElasticReindexer(new ElasticsearchClient(settings), _serializer);

            // Act
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken));

            // Assert
            var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
            Assert.True(aliases.TryGetProperty(applied ? work.NewIndex : work.OldIndex, out _));
            var write = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                $"/{work.OldIndex}/_doc/rejected", PostData.String("{}"), TestCancellationToken);
            Assert.Equal(quiesce ? 403 : 201, write.ApiCallDetails.HttpStatusCode);
            Assert.Equal(1, dispatches);
            Assert.False(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
            await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() =>
                Reindexer().ReindexAsync(work, cancellationToken: TestCancellationToken));
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task QuiescedCutover_WhenLeaseIsLostInsideProgress_StopsBeforePromotion(bool queued)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            var provider = _configuration.LockProvider;
            string resource = ElasticReindexer.GetLockName(work.Alias);
            await using var lease = await provider.AcquireAsync(resource, TimeSpan.FromMinutes(1), TestCancellationToken);
            ILock? successor = null;
            await using var releaseSuccessor = new AsyncDisposableAction(async () =>
            {
                if (successor is not null)
                    await successor.DisposeAsync();
            });

            async Task ReportProgressAsync(int percent, string? message)
            {
                if (percent is 98)
                {
                    await provider.ReleaseAsync(resource);
                    successor = await provider.AcquireAsync(resource, TimeSpan.FromMinutes(1), TestCancellationToken);
                }
            }

            // Act
            await Assert.ThrowsAsync<LockException>(() => queued
                ? new ReindexWorkItemHandler(_configuration).HandleItemAsync(new WorkItemContext(work, "reindex", lease, TestCancellationToken, ReportProgressAsync))
                : Reindexer().ReindexAsync(work, ReportProgressAsync, lease, TestCancellationToken));

            // Assert
            Assert.NotNull(successor);
            var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
            Assert.True(aliases.TryGetProperty(work.OldIndex, out _));
            Assert.False(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
            await PutDocumentAsync(work.Alias, "writes-restored");
        });

    [Theory]
    [InlineData(HttpStatusCode.BadGateway)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.GatewayTimeout)]
    public Task ReindexDispatch_WhenGatewayDoesNotConfirm_LeavesSingleTaskIntent(HttpStatusCode status)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            var node = Assert.Single(_client.Transport.Configuration.NodePool.Nodes).Uri;
            int dispatches = 0;
            using var invoker = new HttpRequestInvoker((inner, _) => new CutoverHandler(inner, (request, send, token) =>
            {
                if (!String.Equals(request.RequestUri?.AbsolutePath, "/_reindex", StringComparison.Ordinal))
                    return send(request, token);

                Interlocked.Increment(ref dispatches);
                var lost = new HttpResponseMessage(status) { Content = new StringContent("{}") };
                lost.Headers.Add("X-Elastic-Product", "Elasticsearch");
                return Task.FromResult(lost);
            }));
            var client = new ElasticsearchClient(new ElasticsearchClientSettings(new StaticNodePool([node, new UriBuilder(node) { Host = "localhost" }.Uri]), invoker)
                .DisablePing().MaximumRetries(1));

            // Act
            await Assert.ThrowsAsync<ReindexIncompleteException>(() =>
                new ElasticReindexer(client, _serializer).ReindexAsync(work, cancellationToken: TestCancellationToken));

            // Assert
            Assert.Equal(1, dispatches);
            var record = await ReindexSafetyState.ReadAsync(_client, ReindexSafetyState.GetId("task", work.NewIndex), TestCancellationToken);
            Assert.NotNull(record);
            Assert.Null(record.TaskId);
            Assert.Empty(await IdsAsync(work.NewIndex));
        });

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task SourceBlock_WhenMutationResponseIsLost_RequiresRecovery(bool acquiring)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            var node = Assert.Single(_client.Transport.Configuration.NodePool.Nodes).Uri;
            string path = $"/{work.OldIndex}" + (acquiring ? "/_block/write" : "/_settings");
            int dispatches = 0;
            using var invoker = new HttpRequestInvoker((inner, _) => new CutoverHandler(inner, async (request, send, token) =>
            {
                var response = await send(request, token);
                if (request.Method != System.Net.Http.HttpMethod.Put || !String.Equals(request.RequestUri?.AbsolutePath, path, StringComparison.Ordinal))
                    return response;

                response.Dispose();
                Interlocked.Increment(ref dispatches);
                var lost = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) { Content = new StringContent("{}") };
                lost.Headers.Add("X-Elastic-Product", "Elasticsearch");
                return lost;
            }));
            var client = new ElasticsearchClient(new ElasticsearchClientSettings(new StaticNodePool([node, new UriBuilder(node) { Host = "localhost" }.Uri]), invoker)
                .DisablePing().MaximumRetries(1));

            // Act
            await Assert.ThrowsAsync<RepositoryException>(async () =>
            {
                await using var block = await IndexWriteBlock.ApplyAsync(client, work, _logger, TestCancellationToken);
                await block.ReleaseAsync();
            });

            // Assert
            Assert.Equal(1, dispatches);
            var write = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                $"/{work.OldIndex}/_doc/probe", PostData.String("{}"), TestCancellationToken);
            Assert.Equal(acquiring ? 403 : 201, write.ApiCallDetails.HttpStatusCode);
            await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => IndexWriteBlock.RecoverAsync(_client, work, _logger, TestCancellationToken));
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task QuiescedCutover_KeepsRetiredSourceFencedThroughCleanup(bool deleteOld)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            work = work with { DeleteOld = deleteOld };
            await PutDocumentAsync(work.OldIndex, "existing");
            var node = Assert.Single(_client.Transport.Configuration.NodePool.Nodes).Uri;
            int? statusAtCleanup = null;
            using var invoker = new HttpRequestInvoker((inner, _) => new CutoverHandler(inner, async (request, send, token) =>
            {
                if (request.Method == System.Net.Http.HttpMethod.Delete && String.Equals(request.RequestUri?.AbsolutePath, $"/{work.OldIndex}", StringComparison.Ordinal))
                {
                    var write = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                        $"/{work.OldIndex}/_doc/rejected", PostData.String("{}"), token);
                    statusAtCleanup = write.ApiCallDetails.HttpStatusCode;
                }
                return await send(request, token);
            }));
            var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(node), invoker));

            // Act
            await new ElasticReindexer(client, _serializer).ReindexAsync(work, cancellationToken: TestCancellationToken);

            // Assert
            await PutDocumentAsync(work.Alias, "after-cutover");
            Assert.Equal(["after-cutover", "existing"], await IdsAsync(work.NewIndex));
            Assert.True(await Reindexer().HasCompletionEvidenceAsync(work, TestCancellationToken));
            if (deleteOld)
                Assert.Equal(403, statusAtCleanup);
            else
            {
                var write = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                    $"/{work.OldIndex}/_doc/rejected", PostData.String("{}"), TestCancellationToken);
                Assert.Equal(403, write.ApiCallDetails.HttpStatusCode);
            }
        });

    private sealed class CutoverHandler(HttpMessageHandler inner,
        Func<HttpRequestMessage, Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>>, CancellationToken, Task<HttpResponseMessage>> handle) : DelegatingHandler(inner)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => handle(request, base.SendAsync, cancellationToken);
    }

    [Theory]
    [InlineData("applying", false)]
    [InlineData("applied", true)]
    public Task AmbiguousOrWrongGenerationOwnership_DoesNotClearTheBlock(string phase, bool wrongGeneration)
        => WithIndexesAsync(async work =>
        {
            string uuid = await ReindexSafetyState.ReadIndexUuidAsync(_client, work.OldIndex, TestCancellationToken);
            var entry = new ReindexSafetyState.Entry("block", work.OldIndex, work.NewIndex, work.Alias,
                wrongGeneration ? "another-generation" : uuid, Phase: phase);
            await ReindexSafetyState.WriteAsync(_client, ReindexSafetyState.GetId("block", work.OldIndex), entry, true, TestCancellationToken);
            await SendAsync(HttpMethod.PUT, $"/{work.OldIndex}/_block/write");

            await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => IndexWriteBlock.RecoverAsync(_client, work, _logger, TestCancellationToken));

            var response = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT,
                $"/{work.OldIndex}/_doc/still-blocked", PostData.String("{}"), TestCancellationToken);
            Assert.Equal(403, response.ApiCallDetails.HttpStatusCode);
        });

    [Fact]
    public Task StaleWorker_CannotUpdateOrRemoveANewerOwnershipRecord()
        => WithIndexesAsync(async work =>
        {
            string id = ReindexSafetyState.GetId("task", work.NewIndex);
            var old = new ReindexSafetyState.Entry("task", work.OldIndex, work.NewIndex, work.Alias, String.Empty);
            await ReindexSafetyState.WriteAsync(_client, id, old, true, TestCancellationToken);
            await ReindexSafetyState.DeleteAsync(_client, id, old.OwnerToken, TestCancellationToken);
            var current = old with { OwnerToken = "new-owner" };
            await ReindexSafetyState.WriteAsync(_client, id, current, true, TestCancellationToken);

            await Assert.ThrowsAsync<RepositoryException>(() => ReindexSafetyState.WriteAsync(_client, id, old, false, TestCancellationToken));
            await Assert.ThrowsAsync<RepositoryException>(() => ReindexSafetyState.DeleteAsync(_client, id, old.OwnerToken, TestCancellationToken));

            Assert.Equal(current, await ReindexSafetyState.ReadAsync(_client, id, TestCancellationToken));
        });

    [Fact]
    public Task UnknownDispatch_RemainsFencedWithoutStartingAnotherTask()
        => WithIndexesAsync(async work =>
        {
            string id = ReindexSafetyState.GetId("task", work.NewIndex);
            var intent = new ReindexSafetyState.Entry("task", work.OldIndex, work.NewIndex, work.Alias, String.Empty);
            await ReindexSafetyState.WriteAsync(_client, id, intent, true, TestCancellationToken);

            await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => ReindexTaskLease.AcquireAsync(_client, work, _logger, TestCancellationToken));

            Assert.Equal(intent, await ReindexSafetyState.ReadAsync(_client, id, TestCancellationToken));
            Assert.Empty(await IdsAsync(work.NewIndex));
        });

    [Fact]
    public Task CancelledCopy_ConfirmsServerTaskStoppedBeforeClearingItsFence()
        => WithIndexesAsync(async work =>
        {
            foreach (string id in new[] { "a", "b", "c" })
                await PutDocumentAsync(work.OldIndex, id);
            work = work with { ReindexBatchSize = 1, ReindexRequestsPerSecond = 1 };
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
            string? taskId = null;
            string fence = ReindexSafetyState.GetId("task", work.NewIndex);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Reindexer().ReindexAsync(work, async (progress, _) =>
            {
                if (progress is > 0 and < 90 && taskId is null)
                {
                    taskId = (await ReindexSafetyState.ReadAsync(_client, fence, TestCancellationToken))?.TaskId;
                    Assert.NotNull(taskId);
                    cancellation.Cancel();
                }
            }, cancellation.Token));

            Assert.NotNull(taskId);
            var status = await _client.Tasks.GetAsync(taskId, TestCancellationToken);
            Assert.True(status.ApiCallDetails.HttpStatusCode is 404 || status.IsValidResponse && status.Completed);
            Assert.Null(await ReindexSafetyState.ReadAsync(_client, fence, TestCancellationToken));
        });

    [Fact]
    public Task UnrecordedRetiredDestination_CannotMoveANewerAliasBackwards()
        => WithIndexesAsync(async work =>
        {
            // The alias advanced past this old source. Its absence on the retired destination is not
            // permission to run an old migration again when completion evidence is missing.
            string newer = work.Alias + "-v3";
            try
            {
                await SendAsync(HttpMethod.PUT, "/" + newer);
                await SendAsync(HttpMethod.POST, "/_aliases", new
                {
                    actions = new object[]
                {
                    new { remove = new { index = work.OldIndex, alias = work.Alias } },
                    new { add = new { index = newer, alias = work.Alias } }
                }
                });
                await Assert.ThrowsAsync<ReindexCompletionUnknownException>(() => Reindexer().ReindexAsync(work, cancellationToken: TestCancellationToken));
                var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
                Assert.True(aliases.TryGetProperty(newer, out _));
                Assert.False(aliases.TryGetProperty(work.NewIndex, out _));
            }
            finally
            {
                await SendAsync(HttpMethod.DELETE, "/" + newer + "?ignore_unavailable=true");
            }
        });

    private ElasticReindexer Reindexer() => new(_client, _serializer, Log.CreateLogger<ElasticReindexer>());

    [Fact]
    public Task CopyPass_WhenOnlyThrottlingFailuresAreReported_RetriesAndCompletes()
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            int injected = 0;
            var reindexer = ThrottledReindexer(InjectCompletedFailures(work, 429, () => Interlocked.Increment(ref injected) is 1));

            // Act
            await reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken);

            // Assert
            Assert.True(injected >= 2, "The throttled first attempt must be followed by a clean retry.");
            Assert.Equal(["existing"], await IdsAsync(work.NewIndex));
            var errorIndex = await _client.Indices.ExistsAsync(ElasticReindexer.GetFailureIndexName(work.NewIndex), TestCancellationToken);
            Assert.False(errorIndex.Exists);
        });

    [Theory]
    [InlineData(429)]
    [InlineData(503)]
    public Task CopyPass_WhenThrottlingRetriesAreExhausted_RecordsFailuresAndThrows(int status)
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            int injected = 0;
            var reindexer = ThrottledReindexer(InjectCompletedFailures(work, status, () =>
            {
                Interlocked.Increment(ref injected);
                return true;
            }));

            // Act
            var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken));

            // Assert
            Assert.Equal(ElasticReindexer.MaxThrottleRetries + 1, injected);
            Assert.Contains("still throttling", ex.Message);
            await SendAsync(HttpMethod.POST, $"/{ElasticReindexer.GetFailureIndexName(work.NewIndex)}/_refresh");
            Assert.Equal(["existing"], await IdsAsync(ElasticReindexer.GetFailureIndexName(work.NewIndex)));
            var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
            Assert.True(aliases.TryGetProperty(work.OldIndex, out _));
        });

    [Fact]
    public Task CopyStart_WhenElasticsearchRejectsForLoad_RetriesTheStart()
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            int dispatches = 0;
            var reindexer = ThrottledReindexer((request, send, token) =>
            {
                if (request.Method != System.Net.Http.HttpMethod.Post || !String.Equals(request.RequestUri?.AbsolutePath, "/_reindex", StringComparison.Ordinal)
                    || Interlocked.Increment(ref dispatches) is not 1)
                    return send(request, token);

                return Task.FromResult(JsonResponse(HttpStatusCode.TooManyRequests,
                    """{"error":{"type":"es_rejected_execution_exception","reason":"rejected execution of coordinating operation"},"status":429}"""));
            });

            // Act
            await reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken);

            // Assert
            Assert.True(dispatches >= 2);
            Assert.Equal(["existing"], await IdsAsync(work.NewIndex));
            Assert.Null(await ReindexSafetyState.ReadAsync(_client, ReindexSafetyState.GetId("task", work.NewIndex), TestCancellationToken));
        });

    [Fact]
    public Task CopyPass_WhenFailureIndexRejectsWrites_StillReportsTheIncompleteCopy()
        => WithIndexesAsync(async work =>
        {
            // Arrange
            await PutDocumentAsync(work.OldIndex, "existing");
            string errorIndex = ElasticReindexer.GetFailureIndexName(work.NewIndex);
            await SendAsync(HttpMethod.PUT, "/" + errorIndex, new { settings = new { number_of_replicas = 0, blocks = new { write = true } } });
            var reindexer = ThrottledReindexer(InjectCompletedFailures(work, 400, () => true));

            // Act
            var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindexer.ReindexAsync(work, cancellationToken: TestCancellationToken));

            // Assert
            Assert.Contains("failed to copy", ex.Message);
            var aliases = await SendAsync(HttpMethod.GET, $"/_alias/{work.Alias}");
            Assert.True(aliases.TryGetProperty(work.OldIndex, out _));
        });

    /// <summary>A reindexer whose transport passes every request through <paramref name="handle"/>, with no throttle backoff.</summary>
    private ElasticReindexer ThrottledReindexer(Func<HttpRequestMessage, Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>>, CancellationToken, Task<HttpResponseMessage>> handle)
    {
        var node = Assert.Single(_client.Transport.Configuration.NodePool.Nodes).Uri;
        var invoker = new HttpRequestInvoker((inner, _) => new CutoverHandler(inner, handle));
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(node), invoker));
        return new ElasticReindexer(client, _serializer, Log.CreateLogger<ElasticReindexer>()) { ThrottleRetryDelay = _ => TimeSpan.Zero };
    }

    /// <summary>
    /// Adds one document failure with <paramref name="status"/> to completed copy-task statuses whenever
    /// <paramref name="inject"/> returns true, the way Elasticsearch reports documents its bulk retries gave up on.
    /// </summary>
    private static Func<HttpRequestMessage, Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>>, CancellationToken, Task<HttpResponseMessage>> InjectCompletedFailures(
        ReindexWorkItem work, int status, Func<bool> inject)
        => async (request, send, token) =>
        {
            var response = await send(request, token);
            if (request.Method != System.Net.Http.HttpMethod.Get || request.RequestUri?.AbsolutePath.StartsWith("/_tasks/", StringComparison.Ordinal) is not true)
                return response;

            string body = await response.Content.ReadAsStringAsync(token);
            if (JsonNode.Parse(body) is not JsonObject root || root["completed"]?.GetValue<bool>() is not true
                || root["response"] is not JsonObject result || result["failures"] is not JsonArray failures || !inject())
                return Replace(response, body);

            failures.Add(new JsonObject
            {
                ["index"] = work.NewIndex,
                ["id"] = "existing",
                ["status"] = status,
                ["cause"] = new JsonObject { ["type"] = "es_rejected_execution_exception", ["reason"] = "rejected execution of {coordinating} operation" }
            });
            return Replace(response, root.ToJsonString());
        };

    private static HttpResponseMessage Replace(HttpResponseMessage original, string body)
    {
        var status = original.StatusCode;
        original.Dispose();
        return JsonResponse(status, body);
    }

    private static HttpResponseMessage JsonResponse(HttpStatusCode status, string body)
    {
        var response = new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        response.Headers.Add("X-Elastic-Product", "Elasticsearch");
        return response;
    }

    private async Task WithIndexesAsync(Func<ReindexWorkItem, Task> action, int shards = 2)
    {
        string prefix = "audit-reindex-" + Guid.NewGuid().ToString("N");
        var work = new ReindexWorkItem { Alias = prefix, OldIndex = prefix + "-v1", NewIndex = prefix + "-v2", QuiesceSource = true };
        try
        {
            foreach (string index in new[] { work.OldIndex, work.NewIndex })
                await SendAsync(HttpMethod.PUT, "/" + index, new
                {
                    settings = new { number_of_shards = shards, number_of_replicas = 0 },
                    mappings = new { properties = new { id = new { type = "keyword" }, isDeleted = new { type = "boolean" }, updatedUtc = new { type = "date" } } },
                    aliases = index == work.OldIndex ? new Dictionary<string, object> { [work.Alias] = new { } } : new Dictionary<string, object>()
                });
            await action(work);
        }
        finally
        {
            await SendAsync(HttpMethod.DELETE, $"/{work.OldIndex},{work.NewIndex},{ElasticReindexer.GetFailureIndexName(work.NewIndex)}?ignore_unavailable=true");
            foreach (string id in new[] { ReindexSafetyState.GetId("block", work.OldIndex), ReindexSafetyState.GetId("task", work.NewIndex), ReindexSafetyState.GetId("promotion", work.Alias) })
            {
                var entry = await ReindexSafetyState.ReadAsync(_client, id, TestCancellationToken);
                if (entry is not null)
                    await ReindexSafetyState.DeleteAsync(_client, id, entry.OwnerToken, TestCancellationToken);
            }
        }
    }

    private Task PutDocumentAsync(string index, string id, bool deleted = false, string? routing = null)
        => SendAsync(HttpMethod.PUT, $"/{index}/_doc/{id}?refresh=true" + (routing is null ? "" : "&routing=" + routing),
            new { id, isDeleted = deleted, updatedUtc = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc) });

    private async Task<string[]> IdsAsync(string index)
    {
        var result = await SendAsync(HttpMethod.POST, $"/{index}/_search", new { size = 2000, _source = false });
        ReindexResponse.RequireCompleteSearch(result);
        return result.GetProperty("hits").GetProperty("hits").EnumerateArray().Select(h => h.GetProperty("_id").GetString()!).Order(StringComparer.Ordinal).ToArray();
    }

    private async Task<JsonElement> SendAsync(HttpMethod method, string path, object? body = null)
    {
        var response = await _client.Transport.RequestAsync<StringResponse>(method, path,
            body is null ? PostData.Empty : PostData.String(JsonSerializer.Serialize(body)), TestCancellationToken);
        Assert.True(response.ApiCallDetails.HasSuccessfulStatusCode, response.Body);
        using var document = JsonDocument.Parse(response.Body!);
        return document.RootElement.Clone();
    }
}
