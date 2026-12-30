using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading.Tasks;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Serializer;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticReindexerTests
{
    [Fact]
    public void GetNoProgressTimeout_WhenBatchSizeNotSpecified_UsesElasticsearchDefaultBatchSize()
    {
        // Arrange
        // No ReindexBatchSize means Elasticsearch applies its own default of 1000 docs/batch, so the
        // expected inter-batch pause is 1000 docs / 1 doc-per-sec = 1000s, extended 3x to 3000s (50 min).
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexRequestsPerSecond = 1 };
        var expectedTimeout = TimeSpan.FromSeconds(3000);

        // Act
        var timeout = ElasticReindexer.GetNoProgressTimeout(workItem);

        // Assert
        Assert.Equal(expectedTimeout, timeout);
    }

    [Fact]
    public void GetNoProgressTimeout_WhenNoThrottleConfigured_ReturnsDefaultTimeout()
    {
        // Arrange
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias" };
        var expectedTimeout = TimeSpan.FromMinutes(10);

        // Act
        var timeout = ElasticReindexer.GetNoProgressTimeout(workItem);

        // Assert
        Assert.Equal(expectedTimeout, timeout);
    }

    [Fact]
    public void GetNoProgressTimeout_WhenThrottleIsGenerous_ReturnsDefaultTimeout()
    {
        // Arrange
        // 1000 docs/batch at 10000 docs/sec is an expected pause of 0.1s - nowhere near the 10 minute
        // default, so the default should still apply rather than shrinking the timeout.
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexBatchSize = 1000, ReindexRequestsPerSecond = 10000 };
        var expectedTimeout = TimeSpan.FromMinutes(10);

        // Act
        var timeout = ElasticReindexer.GetNoProgressTimeout(workItem);

        // Assert
        Assert.Equal(expectedTimeout, timeout);
    }

    [Fact]
    public void GetNoProgressTimeout_WhenThrottleIsRestrictive_ExtendsTimeoutBeyondDefault()
    {
        // Arrange
        // 500 docs/batch at 2 docs/sec is an expected pause of 250s, extended 3x to 750s (12.5 min) -
        // beyond the 10 minute default, so a healthy but slow, intentionally throttled reindex isn't
        // mistaken for a stall and cancelled.
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexBatchSize = 500, ReindexRequestsPerSecond = 2 };
        var expectedTimeout = TimeSpan.FromSeconds(750);

        // Act
        var timeout = ElasticReindexer.GetNoProgressTimeout(workItem);

        // Assert
        Assert.Equal(expectedTimeout, timeout);
    }

    [Fact]
    public void GetNoProgressTimeout_WhenThrottleWouldOverflowTimeSpan_ReturnsMaxValue()
    {
        // Arrange
        // int.MaxValue docs/batch at 0.001 docs/sec is an expected pause of ~2.15 billion seconds,
        // extended 3x to ~6.44 trillion seconds - far beyond TimeSpan's ~29,247 year (~922 billion
        // second) range. Computing this via TimeSpan arithmetic (rather than clamping in double space
        // first) would throw OverflowException instead of returning a usable timeout.
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexBatchSize = int.MaxValue, ReindexRequestsPerSecond = 0.001f };

        // Act
        var timeout = ElasticReindexer.GetNoProgressTimeout(workItem);

        // Assert
        Assert.Equal(TimeSpan.MaxValue, timeout);
    }

    [Fact]
    public void GetStatusRetryDelay_WhenCalledRepeatedly_ProducesVariedDelays()
    {
        // Arrange
        const int failedAttempts = 4;

        // Act
        // With jitter enabled, repeated calls for the same attempt count should not all return
        // the exact same delay - otherwise concurrent callers would still retry in lockstep.
        var delays = Enumerable.Range(0, 25).Select(_ => ElasticReindexer.GetStatusRetryDelay(failedAttempts)).Distinct().ToList();

        // Assert
        Assert.True(delays.Count > 1, "Expected jitter to produce varied delays across repeated calls.");
    }

    [Theory]
    [InlineData(6)]
    [InlineData(10)]
    [InlineData(int.MaxValue)]
    public void GetStatusRetryDelay_WhenExponentialDelayExceedsMax_IsCappedButStillVaries(int failedAttempts)
    {
        // Act
        var delays = Enumerable.Range(0, 25).Select(_ => ElasticReindexer.GetStatusRetryDelay(failedAttempts)).ToList();

        // Assert
        Assert.All(delays, delay => Assert.InRange(delay, TimeSpan.FromSeconds(22.5), TimeSpan.FromSeconds(30)));
        Assert.True(delays.Distinct().Count() > 1, "Expected jitter to produce varied delays across repeated calls.");
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 2)]
    [InlineData(3, 4)]
    [InlineData(4, 8)]
    [InlineData(5, 16)]
    public void GetStatusRetryDelay_WithFailedAttempts_GrowsExponentially(int failedAttempts, int nominalSeconds)
    {
        // Arrange
        // The delay includes +/-25% jitter, so assertions check a range around the nominal
        // (un-jittered) exponential value rather than an exact match.
        var minDelay = TimeSpan.FromSeconds(nominalSeconds * 0.75);
        var maxDelay = TimeSpan.FromSeconds(nominalSeconds * 1.25);

        for (int i = 0; i < 25; i++)
        {
            // Act
            var delay = ElasticReindexer.GetStatusRetryDelay(failedAttempts);

            // Assert
            Assert.InRange(delay, minDelay, maxDelay);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void GetStatusRetryDelay_WithNonPositiveAttempts_ReturnsBaseDelay(int failedAttempts)
    {
        // Arrange
        var minDelay = TimeSpan.FromSeconds(0.75);
        var maxDelay = TimeSpan.FromSeconds(1.25);

        for (int i = 0; i < 25; i++)
        {
            // Act
            var delay = ElasticReindexer.GetStatusRetryDelay(failedAttempts);

            // Assert
            Assert.InRange(delay, minDelay, maxDelay);
        }
    }

    [Theory]
    [InlineData(float.PositiveInfinity)]
    [InlineData(float.NegativeInfinity)]
    public Task ReindexAsync_WithInfiniteRequestsPerSecond_ThrowsArgumentOutOfRangeException(float requestsPerSecond)
    {
        // Arrange
        var reindexer = new ElasticReindexer(null!, new SystemTextJsonSerializer());
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexRequestsPerSecond = requestsPerSecond };

        // Act & Assert
        return Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => reindexer.ReindexAsync(workItem));
    }

    [Fact]
    public Task ReindexAsync_WithNaNRequestsPerSecond_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        var reindexer = new ElasticReindexer(null!, new SystemTextJsonSerializer());
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexRequestsPerSecond = float.NaN };

        // Act & Assert
        return Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => reindexer.ReindexAsync(workItem));
    }

    [Fact]
    public Task ReindexAsync_WithNonPositiveBatchSize_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        var reindexer = new ElasticReindexer(null!, new SystemTextJsonSerializer());
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexBatchSize = 0 };

        // Act & Assert
        return Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => reindexer.ReindexAsync(workItem));
    }

    [Fact]
    public Task ReindexAsync_WithNonPositiveRequestsPerSecond_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        var reindexer = new ElasticReindexer(null!, new SystemTextJsonSerializer());
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "alias", ReindexRequestsPerSecond = -1 };

        // Act & Assert
        return Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => reindexer.ReindexAsync(workItem));
    }

    [Fact]
    public Task ReindexAsync_WithNullWorkItem_ThrowsArgumentNullException()
    {
        // Arrange
        var reindexer = new ElasticReindexer(null!, new SystemTextJsonSerializer());

        // Act & Assert
        return Assert.ThrowsAsync<ArgumentNullException>(() => reindexer.ReindexAsync(null!));
    }

    [Theory]
    [InlineData("GET /old/_alias", 500, "{}", "could not read aliases")]
    [InlineData("GET /new/_alias", 500, "{}", "could not read aliases")]
    [InlineData("HEAD /new", 404, "", "the new index does not exist")]
    [InlineData("GET /old/_stats", 403, "{}", "could not read the sequence numbers")]
    [InlineData("GET /old/_stats", 200, """{ "_shards": { "total": 2, "successful": 1, "failed": 1 }, "_all": {}, "indices": {} }""", "could not read the sequence numbers")]
    [InlineData("GET /old/_settings", 200, """{ "old": { "settings": { "index": { "number_of_shards": "2" } } } }""", "could not read the sequence numbers")]
    [InlineData("GET /old/_settings", 403, "{}", "could not read the settings of old")]
    [InlineData("PUT /old/_block/write", 200, """{ "acknowledged": true, "shards_acknowledged": false, "indices": [{ "name": "old", "blocked": false }] }""", "could not block writes to old")]
    [InlineData("PUT /old/_block/write", 403, "{}", "could not block writes to old")]
    [InlineData("GET /_tasks", 403, "{}", "could not check for other running reindex tasks")]
    [InlineData("GET /_tasks", 200, """{ "nodes": {}, "node_failures": [{ "type": "failed_node_exception", "reason": "Failed node [a]" }] }""", "could not check for other running reindex tasks")]
    [InlineData("POST /old/_refresh", 200, """{ "_shards": { "total": 2, "successful": 1, "failed": 1 } }""", "could not refresh old")]
    [InlineData("POST /_reindex", 429, StubElasticsearch.Rejection, "did not confirm that the reindex started")]
    [InlineData("GET /_tasks/node:1", 500, "{}", "could not be read 11 times in a row")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [], "canceled": "by user request" } }""", "only 4 of 10")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 10, "failures": [], "timed_out": true } }""", "only 10 of 10")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 0, "failures": [], "canceled": "by user request" } }""", "only 0 of 0")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}} }""", "did not return the result")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "error": { "type": "index_not_found_exception", "reason": "no such index [old]" } }""", "index_not_found_exception")]
    public async Task ReindexAsync_WhenACompleteCopyIsNotConfirmed_DoesNotMoveTheAlias(string request, int statusCode, string body, string reason)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { [request] = (statusCode, body) };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains(reason, ex.Reason);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("GET /_alias/alias", "", "could not read aliases")]
    [InlineData("GET /old/_alias", "", "could not read aliases")]
    [InlineData("GET /new/_alias", "", "could not read aliases")]
    [InlineData("GET /old/_settings", "", "could not read the settings of old")]
    [InlineData("GET /old/_stats", "", "could not read the sequence numbers")]
    [InlineData("GET /_tasks", "", "could not check for other running reindex tasks")]
    [InlineData("POST /old/_refresh", "", "could not refresh old")]
    [InlineData("POST /new/_refresh", "", "could not refresh new")]
    [InlineData("POST /_reindex", "", "did not confirm that the reindex started")]
    [InlineData("GET /_tasks/node:1", "", "could not be read 11 times in a row")]
    [InlineData("POST /old/_search", "", "could not read which documents of the old index changed")]
    [InlineData("PUT /old/_block/write", "", "could not block writes to old")]
    [InlineData("POST /_aliases", "", "could not update aliases")]
    [InlineData("POST /_aliases", """{ "message": "no route" }""", "could not update aliases")]
    public async Task ReindexAsync_WhenAGatewayAnswersWithNotFound_KeepsTheAliasAndTheOldIndex(string request, string body, string reason)
    {
        // Arrange - the client counts such a response as valid
        var elasticsearch = new StubElasticsearch { [request] = (404, body) };
        if (request is "POST /old/_search")
        {
            int statsCount = 0;
            elasticsearch.OnRequest = r =>
            {
                if (r is "GET /old/_stats")
                    elasticsearch[r] = (200, StubElasticsearch.CreateStats(9 + ++statsCount));
            };
        }

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains(reason, ex.Reason);
        Assert.DoesNotContain("may have moved", ex.Reason);
        Assert.Equal(request is "POST /_aliases", elasticsearch.Requests.Contains("POST /_aliases"));
        Assert.Equal(elasticsearch.Requests.Contains("PUT /old/_block/write"), elasticsearch.Requests.Contains("PUT /old/_settings"));
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("new")]
    [InlineData("old")]
    public async Task ReindexAsync_WhenTheAliasUpdateIsNotAcknowledged_ChecksWhetherItWasApplied(string aliasedIndex)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["POST /_aliases"] = (200, """{ "acknowledged": false }""") };
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_aliases" || aliasedIndex is "old")
                return;

            elasticsearch["GET /new/_alias"] = (200, """{ "new": { "aliases": { "alias": {} } } }""");
            elasticsearch["GET /old/_alias"] = (200, """{ "old": { "aliases": {} } }""");
        };

        // Act
        var reindex = elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        if (aliasedIndex is "new")
            await reindex;
        else
            Assert.Contains("the aliases may have moved", (await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindex)).Reason);

        Assert.Equal(aliasedIndex is "new" ? 1 : 2, elasticsearch.Requests.Count(r => r is "POST /_aliases"));
        Assert.Equal(aliasedIndex is "new", elasticsearch.Requests.Contains("DELETE /old"));
    }

    [Theory]
    [InlineData("new", 502, "{}")]
    [InlineData("old", 502, "{}")]
    [InlineData("other", 502, "{}")]
    [InlineData("new", 200, "{ not readable")]
    [InlineData("old", 200, "{ not readable")]
    [InlineData("other", 200, "{ not readable")]
    public async Task ReindexAsync_WhenTheAliasResponseIsLost_OnlyContinuesIfTheNewIndexHasTheAlias(string aliasedIndex, int statusCode, string body)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch["POST /_aliases"] = (statusCode, body);
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_aliases" || aliasedIndex is "old")
                return;

            elasticsearch[request] = (404, """{ "error": { "type": "aliases_not_found_exception", "reason": "aliases [alias] missing" }, "status": 404 }""");
            elasticsearch["GET /_alias/alias"] = (200, $$"""{ "{{aliasedIndex}}": { "aliases": { "alias": {} } } }""");
            elasticsearch[$"GET /{aliasedIndex}/_alias"] = (200, $$"""{ "{{aliasedIndex}}": { "aliases": { "alias": {} } } }""");
            elasticsearch["GET /old/_alias"] = (200, """{ "old": { "aliases": {} } }""");
        };

        // Act
        var reindex = elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        if (aliasedIndex is "new")
            await reindex;
        else
            Assert.Contains("the aliases may have moved", (await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindex)).Reason);

        Assert.Equal(aliasedIndex is "new", elasticsearch.Requests.Contains("DELETE /old"));
        Assert.DoesNotContain("PUT /old/_settings", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheNewIndexAlreadyHadTheAlias_DoesNotTakeItForMoved()
    {
        // Arrange - the new version declares the alias, and the update that removes it from the old index is lost
        var workItem = new ReindexWorkItem { OldIndex = "old", NewIndex = "new", Alias = "", DeleteOld = true };
        var elasticsearch = new StubElasticsearch
        {
            ["GET /new/_alias"] = (200, """{ "new": { "aliases": { "alias": {} } } }"""),
            ["POST /_aliases"] = (502, "{}")
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(workItem));

        // Assert
        Assert.Contains("the aliases may have moved", ex.Reason);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheOldIndexHasTheAlias_OnlyMovesItFromThere()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert - Elasticsearch refuses the update if another reindex has just moved the alias
        Assert.Equal("""{"actions":[{"remove":{"index":"old","alias":"alias","must_exist":true}},{"add":{"index":"new","alias":"alias"}}]}""", elasticsearch.AliasUpdate);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheAliasUpdateIsRefused_DoesNotSayThatItMayHaveMoved()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["POST /_aliases"] = (404, """{ "error": { "type": "aliases_not_found_exception", "reason": "aliases [alias] missing" }, "status": 404 }""") };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("could not update aliases", ex.Reason);
        Assert.Contains("PUT /old/_settings", elasticsearch.Requests);
        Assert.Single(elasticsearch.Requests, r => r is "POST /_aliases");
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenItIsUnknownWhetherTheAliasMoved_SaysSoAndKeepsTheWriteBlock()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["POST /_aliases"] = (503, "{}") };
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_aliases")
                return;

            elasticsearch["GET /_alias/alias"] = (503, "{}");
            elasticsearch["GET /new/_alias"] = (503, "{}");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert - a write to the old index would be missing from the new one if the aliases have moved
        Assert.Contains("the aliases may have moved", ex.Reason);
        Assert.Contains("old still refuses writes", ex.Reason);
        Assert.DoesNotContain("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData($$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "error": { "type": "search_phase_execution_exception", "reason": "Partial shards failure", "phase": "query", "grouped": true, "failed_shards": [{{ShardFailure}}] } }""")]
    [InlineData($$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [{{ShardFailure}}] } }""")]
    public async Task ReindexAsync_WhenAShardCannotBeRead_SaysWhy(string task)
    {
        // Arrange - Elasticsearch 9.5 reports it as an error, 8.19 as a failure without a document
        var elasticsearch = new StubElasticsearch
        {
            ["GET /_tasks/node:1"] = (200, task),
            ["HEAD /new-error"] = (200, "")
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("the shard is not available", ex.Reason);
    }

    private const string ShardFailure = """{ "shard": 0, "index": "old", "node": "a", "status": 503, "reason": { "type": "no_shard_available_action_exception", "reason": "the shard is not available" } }""";

    [Theory]
    [InlineData("GET /old/_settings")]
    [InlineData("GET /old/_stats")]
    [InlineData("GET /_tasks")]
    [InlineData("POST /old/_refresh")]
    [InlineData("POST /old/_search")]
    [InlineData("POST /_reindex")]
    [InlineData("POST /old/_count")]
    [InlineData("POST /new/_count")]
    [InlineData("GET /old/_alias")]
    [InlineData("GET /new/_alias")]
    [InlineData("POST /_aliases")]
    public async Task ReindexAsync_WhenARequestIsRejectedDuringTheSwitch_TriesAgain(string request)
    {
        // Arrange - the old index accepts a write until it is blocked
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = current =>
        {
            if (current is "PUT /old/_block/write")
            {
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
                var response = elasticsearch[request];
                elasticsearch[request] = (429, StubElasticsearch.Rejection);
                elasticsearch.OnRequest = next =>
                {
                    if (String.Equals(next, request))
                        elasticsearch[request] = response;
                };
            }
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(request is "POST /_reindex" ? 2 : 1, CountLastPasses(elasticsearch));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(200)]
    [InlineData(502)]
    [InlineData(503)]
    [InlineData(504)]
    public async Task ReindexAsync_WhenItIsUnknownWhetherTheLastPassStarted_DoesNotCopyTwice(int statusCode)
    {
        // Arrange - a proxy answers, so Elasticsearch may have received the request
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "PUT /old/_block/write")
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            elasticsearch["POST /_reindex"] = (statusCode, "<html></html>");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("did not confirm that the reindex started", ex.Reason);
        Assert.Equal(1, CountLastPasses(elasticsearch));
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(HttpRequestError.ConnectionError, 2)]
    [InlineData(HttpRequestError.ResponseEnded, 1)]
    public async Task ReindexAsync_WhenTheLastPassGetsNoAnswer_OnlyTriesAgainIfTheRequestWasNotSent(HttpRequestError error, int expectedPasses)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "PUT /old/_block/write")
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            elasticsearch.ReindexError = new HttpRequestException(error);
        };

        // Act
        var ex = await Record.ExceptionAsync(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Equal(expectedPasses, CountLastPasses(elasticsearch));
        Assert.Equal(expectedPasses is 1, ex is ReindexIncompleteException);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheCatchUpFails_DoesNotMoveTheAlias()
    {
        // Arrange - the old index changes during the first pass
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_reindex")
                return;

            if (elasticsearch.Requests.Count(r => String.Equals(r, request)) > 1)
                elasticsearch["GET /_tasks/node:1"] = (200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [] } }""");

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("only 4 of 10", ex.Reason);
        Assert.DoesNotContain("PUT /old/_block/write", elasticsearch.Requests);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("""{ "took": 1, "timed_out": true, "_shards": { "total": 1, "successful": 1, "failed": 0 }, "hits": { "hits": [] } }""")]
    [InlineData("""{ "took": 1, "timed_out": false, "_shards": { "total": 1, "successful": 0, "failed": 1 }, "hits": { "hits": [] } }""")]
    public async Task ReindexAsync_WhenTheChangesAreIncomplete_DoesNotMoveTheAlias(string changes)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["POST /old/_search"] = (200, changes) };
        elasticsearch.OnRequest = request =>
        {
            if (request is "PUT /old/_block/write")
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("could not read which documents of the old index changed", ex.Reason);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheLastPassFails_AllowsWritesAndKeepsTheAlias()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "PUT /old/_block/write")
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            elasticsearch["GET /_tasks/node:1"] = (200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [] } }""");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("only 4 of 10", ex.Reason);
        Assert.Contains("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenAReplicaMayMissAWrite_CopiesItAgain()
    {
        // Arrange - the catch-up may read from a replica that doesn't have the write yet
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is "POST /_reindex")
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10, globalCheckpoint: 9));
            else if (request is "PUT /old/_block/write")
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(1, CountLastPasses(elasticsearch));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenAnotherProcessBlockedTheOldIndex_LeavesItsBlockAlone()
    {
        // Arrange - Elasticsearch doesn't list an index that already has the block, and doesn't wait for its writes
        var elasticsearch = new StubElasticsearch { ["PUT /old/_block/write"] = (200, """{ "acknowledged": true, "shards_acknowledged": false, "indices": [] }""") };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("already blocked", ex.Reason);
        Assert.DoesNotContain("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(504, "{}")]
    [InlineData(200, "{ not readable")]
    public async Task ReindexAsync_WhenTheBlockIsNotConfirmedAtFirst_RemovesItAndTriesAgain(int statusCode, string body)
    {
        // Arrange - the block may have been applied, and Elasticsearch doesn't confirm it again before it is removed
        var elasticsearch = new StubElasticsearch();
        var confirmed = elasticsearch["PUT /old/_block/write"];
        elasticsearch["PUT /old/_block/write"] = (statusCode, body);
        elasticsearch.OnRequest = request =>
        {
            if (request is "PUT /old/_block/write")
                elasticsearch[request] = (200, """{ "acknowledged": true, "shards_acknowledged": false, "indices": [] }""");
            else if (request is "PUT /old/_settings")
                elasticsearch["PUT /old/_block/write"] = confirmed;
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(["PUT /old/_block/write", "PUT /old/_settings", "PUT /old/_block/write"], elasticsearch.Requests.Where(r => r.StartsWith("PUT ")));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheBlockIsAppliedAfterATimeout_RemovesItAndTriesAgain()
    {
        // Arrange - Elasticsearch applies the block of the first request only after writes were allowed again
        var elasticsearch = new StubElasticsearch();
        var confirmed = elasticsearch["PUT /old/_block/write"];
        elasticsearch["PUT /old/_block/write"] = (504, "{}");
        elasticsearch.OnRequest = request =>
        {
            if (request is "PUT /old/_settings")
                elasticsearch["PUT /old/_block/write"] = elasticsearch.Requests.Count(r => String.Equals(r, request)) is 1 ? (200, """{ "acknowledged": true, "shards_acknowledged": false, "indices": [] }""") : confirmed;
        };

        // Act
        await elasticsearch.CreateReindexer(maxAttempts: 3).ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(["PUT /old/_block/write", "PUT /old/_settings", "PUT /old/_block/write", "PUT /old/_settings", "PUT /old/_block/write"], elasticsearch.Requests.Where(r => r.StartsWith("PUT ")));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WithAThrottle_DoesNotSlowDownTheCopyThatBlocksWrites()
    {
        // Arrange - the old index changes during each pass
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is "POST /_reindex" && elasticsearch.ReindexQueries.Count is 0)
            {
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            }
            else if (request is "PUT /old/_block/write")
            {
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(11));
                elasticsearch["POST /old/_search"] = (200, StubElasticsearch.CreateChange(11));
            }
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem with { ReindexRequestsPerSecond = 50 });

        // Assert
        Assert.Equal(1, CountLastPasses(elasticsearch));
        Assert.Equal([true, true, false], elasticsearch.ReindexQueries.Select(q => q.Contains("requests_per_second=50")));
    }

    [Fact]
    public async Task ReindexAsync_WhenTheChangesDoNotFitInOnePage_CopiesEveryPage()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is "PUT /old/_block/write")
                elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(11));
            else if (request is "POST /old/_search")
                elasticsearch["POST /old/_search"] = (200, StubElasticsearch.CreateChange(11));
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(2, CountLastPasses(elasticsearch));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    // Results of a reindex task on an overloaded cluster. A bulk or search request that is rejected as a whole is reported as an error.
    private const string RejectedBulk = """ "error": { "type": "es_rejected_execution_exception", "reason": "rejected execution of coordinating operation" } """;
    private const string RejectedByCircuitBreaker = """ "error": { "type": "circuit_breaking_exception", "reason": "[request] Data too large, data for [reindex_bulk_batch]" } """;
    private const string RejectedSearch = """ "error": { "type": "search_phase_execution_exception", "reason": "all shards failed", "caused_by": { "type": "es_rejected_execution_exception", "reason": "rejected execution" } } """;
    private const string RejectedShard = """ "error": { "type": "search_phase_execution_exception", "reason": "Partial shards failure", "failed_shards": [{ "shard": 0, "index": "old", "reason": { "type": "es_rejected_execution_exception", "reason": "rejected execution" } }] } """;
    private const string RejectedDocuments = """ "response": { "total": 10, "updated": 8, "failures": [{ "index": "new", "id": "1", "status": 429, "cause": { "type": "es_rejected_execution_exception", "reason": "rejected execution of primary operation" } }, { "index": "new", "status": 503, "cause": { "type": "unavailable_shards_exception", "reason": "primary shard is not active" } }] } """;

    [Theory]
    [InlineData(RejectedBulk, true)]
    [InlineData(RejectedByCircuitBreaker, true)]
    [InlineData(RejectedSearch, true)]
    [InlineData(RejectedShard, true)]
    [InlineData(RejectedDocuments, true)]
    [InlineData(""" "error": { "type": "script_exception", "reason": "compile error" } """, false)]
    [InlineData(""" "response": { "total": 10, "failures": [{ "index": "new", "id": "1", "status": 400 }] } """, false)]
    public async Task ReindexAsync_WhenElasticsearchIsOverloaded_SaysHowToReduceTheLoad(string result, bool isOverloaded)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(result) };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Equal(isOverloaded, ex.Reason.Contains($"lower {nameof(ReindexWorkItem.ReindexBatchSize)}"));
    }

    [Theory]
    [InlineData("HEAD /new-error")]
    [InlineData("POST /old/_search")]
    [InlineData("POST /new-error/_doc")]
    public async Task ReindexAsync_WhenFailuresCannotBeRecorded_StillReportsTheIncompleteCopy(string request)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedDocuments) };
        elasticsearch.OnRequest = current =>
        {
            if (String.Equals(current, request))
                throw new IOException("Unexpected end of stream");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("2 failure(s) while copying documents", ex.Reason);
    }

    private static (int StatusCode, string Body) GetTaskResponse(string result) => (200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, {{result}} }""");

    private static int CountLastPasses(StubElasticsearch elasticsearch)
    {
        return elasticsearch.Requests.SkipWhile(r => r is not "PUT /old/_block/write").Count(r => r is "POST /_reindex");
    }

    [Theory]
    [InlineData("POST /old/_count", 503, "{}")]
    [InlineData("POST /new/_count", 200, """{ "count": 11, "_shards": { "total": 1, "successful": 1, "failed": 0 } }""")]
    public async Task ReindexAsync_WhenTheCountsDoNotMatch_KeepsTheOldIndex(string request, int statusCode, string body)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { [request] = (statusCode, body) };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Contains("POST /_aliases", elasticsearch.Requests);
        Assert.DoesNotContain("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReindexAsync_WhenTheNewIndexHoldsFewerDocuments_OnlyMovesTheAliasWithAStartTime(bool hasStartTime)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["POST /new/_count"] = (200, """{ "count": 9, "_shards": { "total": 1, "successful": 1, "failed": 0 } }""") };
        var workItem = StubElasticsearch.WorkItem with { StartUtc = hasStartTime ? DateTime.UnixEpoch : null };

        // Act
        var ex = await Record.ExceptionAsync(() => elasticsearch.CreateReindexer().ReindexAsync(workItem));

        // Assert
        Assert.Equal(!hasStartTime, ex is ReindexIncompleteException);
        Assert.Equal(hasStartTime, elasticsearch.Requests.Contains("POST /_aliases"));
        Assert.Equal(!hasStartTime, elasticsearch.Requests.Contains("PUT /old/_settings"));
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(200, """{ "acknowledged": true }""", true)]
    [InlineData(403, "{}", false)]
    [InlineData(404, "", false)]
    public async Task ReindexAsync_WhenTheOldIndexIsDeleted_OnlyReportsItIfElasticsearchConfirmsIt(int statusCode, string body, bool isDeleted)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["DELETE /old"] = (statusCode, body) };
        var messages = new List<string?>();

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem, (_, message) =>
        {
            messages.Add(message);
            return Task.CompletedTask;
        });

        // Assert
        Assert.Equal(isDeleted, messages.Contains("Deleted index: old"));
    }

    [Fact]
    public async Task ReindexAsync_WhenItFailsAfterTheAliasMoved_KeepsTheWriteBlock()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is "POST /_aliases")
                elasticsearch["GET /_tasks"] = (403, "{}");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("the aliases have moved", ex.Reason);
        Assert.DoesNotContain("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ReindexAsync_WhenTheScriptSkipsADocumentInAnyPass_KeepsTheOldIndex(int skippingPass)
    {
        // Arrange - the old index changes during the first two passes, so that the catch-up and the last pass have something to copy
        var elasticsearch = new StubElasticsearch();
        var completed = elasticsearch["GET /_tasks/node:1"];
        int passes = 0;
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_reindex")
                return;

            passes++;
            elasticsearch["GET /_tasks/node:1"] = passes == skippingPass ? GetTaskResponse(""" "response": { "total": 1, "noops": 1, "failures": [] } """) : completed;
            if (passes > 2)
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(9 + passes));
            elasticsearch["POST /old/_search"] = (200, StubElasticsearch.CreateChange(9 + passes));
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(3, passes);
        Assert.Contains("POST /_aliases", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(RejectedBulk)]
    [InlineData(RejectedByCircuitBreaker)]
    [InlineData(RejectedSearch)]
    [InlineData(RejectedShard)]
    [InlineData(RejectedDocuments)]
    public async Task ReindexAsync_WhenElasticsearchIsOverloadedAtFirst_WaitsAndCopiesAgain(string result)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        var completed = elasticsearch["GET /_tasks/node:1"];
        elasticsearch["GET /_tasks/node:1"] = GetTaskResponse(result);
        elasticsearch.OnRequest = _ =>
        {
            if (elasticsearch.Requests.Count(r => r is "POST /_reindex") is 4)
                elasticsearch["GET /_tasks/node:1"] = completed;
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Contains("DELETE /old", elasticsearch.Requests);
        Assert.DoesNotContain(elasticsearch.Requests, r => r.Contains("new-error"));
        Assert.Collection(elasticsearch.Delays,
            delay => Assert.InRange(delay, TimeSpan.FromSeconds(3.75), TimeSpan.FromSeconds(6.25)),
            delay => Assert.InRange(delay, TimeSpan.FromSeconds(7.5), TimeSpan.FromSeconds(12.5)),
            delay => Assert.InRange(delay, TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(25)));
    }

    [Fact]
    public async Task ReindexAsync_WhenElasticsearchStaysOverloaded_OnlyRecordsTheLastFailures()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedDocuments) };

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Equal(4, elasticsearch.Requests.Count(r => r is "POST /_reindex"));
        Assert.Single(elasticsearch.Requests, "POST /new-error/_doc");
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(""" "error": { "type": "script_exception", "reason": "compile error" } """)]
    [InlineData(""" "error": { "type": "search_phase_execution_exception", "reason": "Partial shards failure", "failed_shards": [{ "reason": { "type": "es_rejected_execution_exception" } }, { "reason": { "type": "script_exception" } }] } """)]
    [InlineData(""" "response": { "total": 10, "failures": [{ "index": "new", "id": "1", "status": 429 }, { "index": "new", "id": "2", "status": 400 }] } """)]
    [InlineData(""" "response": { "total": 10, "failures": [{ "index": "new", "id": "1", "status": 429 }], "canceled": "by user request" } """)]
    public async Task ReindexAsync_WhenLoadIsNotTheOnlyProblem_FailsAtOnce(string result)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(result) };

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Single(elasticsearch.Requests, "POST /_reindex");
        Assert.Empty(elasticsearch.Delays);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheCatchUpIsRepeated_DoesNotLeaveItsChangesForTheLastPass()
    {
        // Arrange - the old index changes before every catch-up, and the first three of them are rejected
        var elasticsearch = new StubElasticsearch();
        var completed = elasticsearch["GET /_tasks/node:1"];
        int copies = 0;
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_reindex")
                return;

            copies++;
            elasticsearch["GET /_tasks/node:1"] = copies is >= 2 and <= 4 ? GetTaskResponse(RejectedBulk) : completed;
            if (copies > 4)
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(9 + copies));
            elasticsearch["POST /old/_search"] = (200, StubElasticsearch.CreateChange(9 + copies));
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert - the old index refuses writes during the last pass
        Assert.Equal(5, copies);
        Assert.Equal(0, CountLastPasses(elasticsearch));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheLastPassIsRejectedForLoad_AllowsWritesInsteadOfCopyingAgain()
    {
        // Arrange - the old index accepts a write until it is blocked
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "PUT /old/_block/write")
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            elasticsearch["GET /_tasks/node:1"] = GetTaskResponse(RejectedDocuments);
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains(nameof(ReindexWorkItem.ReindexBatchSize), ex.Reason);
        Assert.Equal(1, CountLastPasses(elasticsearch));
        Assert.Empty(elasticsearch.Delays);
        Assert.Single(elasticsearch.Requests, "POST /new-error/_doc");
        Assert.Contains("PUT /old/_settings", elasticsearch.Requests);
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("old", 1, 4)]
    [InlineData("new", 1, 1)]
    [InlineData("new", 2, 2)]
    public async Task ReindexAsync_WithAStartTimeAndRejectedForLoad_OnlyCopiesAgainIfTheNewIndexIsNotInUse(string aliasedIndex, int firstRejectedCopy, int expectedCopies)
    {
        // Arrange - with a start time, the alias can already point to the new index. The second copy is the catch-up.
        var elasticsearch = new StubElasticsearch { ["GET /_alias/alias"] = (200, $$"""{ "{{aliasedIndex}}": { "aliases": { "alias": {} } } }""") };
        int copies = 0;
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_reindex")
                return;

            elasticsearch["GET /old/_stats"] = (200, StubElasticsearch.CreateStats(10));
            if (++copies >= firstRejectedCopy)
                elasticsearch["GET /_tasks/node:1"] = GetTaskResponse(RejectedBulk);
        };

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem with { StartUtc = DateTime.UtcNow }));

        // Assert
        Assert.Equal(expectedCopies, copies);
        Assert.Equal(expectedCopies - firstRejectedCopy, elasticsearch.Delays.Count);
    }

    [Fact]
    public async Task ReindexAsync_WhenTheCallerStopsDuringTheWait_DoesNotCopyAgain()
    {
        // Arrange - the callback also throws when the lock was lost, so another process may be reindexing by now
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedBulk) };

        // Act
        await Assert.ThrowsAsync<OperationCanceledException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem,
            (_, _) => elasticsearch.Delays.Count > 0 ? throw new OperationCanceledException() : Task.CompletedTask));

        // Assert
        Assert.Single(elasticsearch.Requests, "POST /_reindex");
    }

    [Fact]
    public async Task ReindexAsync_WhenAnotherReindexMovesTheAliasDuringTheWait_DoesNotCopyAgain()
    {
        // Arrange - the other reindex doesn't share a lock with this one, and finds no running task to cancel
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedBulk) };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem, (_, _) =>
        {
            if (elasticsearch.Delays.Count > 0)
                elasticsearch["GET /_alias/alias"] = (200, """{ "new": { "aliases": { "alias": {} } } }""");

            return Task.CompletedTask;
        }));

        // Assert - copying again would replace newer documents in the new index
        Assert.Contains("the aliases have moved", ex.Reason);
        Assert.Single(elasticsearch.Requests, "POST /_reindex");
    }

    [Theory]
    [InlineData(200, """{ "new": { "settings": { "index": { "uuid": "b" } } } }""", "created again")]
    [InlineData(404, """{ "error": { "type": "index_not_found_exception", "reason": "no such index [new]" }, "status": 404 }""", "no such index")]
    public async Task ReindexAsync_WhenTheNewIndexIsDeletedBeforeCopyingAgain_DoesNotMoveTheAlias(int statusCode, string settings, string reason)
    {
        // Arrange - the rejected copy may already have created the index again, but without its mappings
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedBulk) };
        var completed = new StubElasticsearch()["GET /_tasks/node:1"];
        elasticsearch.OnRequest = _ =>
        {
            if (elasticsearch.Delays.Count is 0)
                return;

            elasticsearch["GET /new/_settings"] = (statusCode, settings);
            elasticsearch["GET /_tasks/node:1"] = completed;
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert - every document would be copied again, so the document counts wouldn't reveal it
        Assert.Contains(reason, ex.Reason);
        Assert.Single(elasticsearch.Requests, "POST /_reindex");
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
    }

    [Fact]
    public async Task ReindexAsync_WhenOverloadedAndTheNewVersionDeclaresTheAlias_CopiesAgain()
    {
        // Arrange - both indexes have the alias until the reindex removes it from the old one
        var elasticsearch = new StubElasticsearch { ["GET /_alias/alias"] = (200, """{ "old": { "aliases": { "alias": {} } }, "new": { "aliases": { "alias": {} } } }""") };
        var completed = elasticsearch["GET /_tasks/node:1"];
        elasticsearch["GET /_tasks/node:1"] = GetTaskResponse(RejectedBulk);
        elasticsearch.OnRequest = _ =>
        {
            if (elasticsearch.Delays.Count > 0)
                elasticsearch["GET /_tasks/node:1"] = completed;
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Equal(2, elasticsearch.Requests.Count(r => r is "POST /_reindex"));
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData(201)]
    [InlineData(403)]
    public async Task ReindexAsync_WhenRecordingAFailure_DoesNotLogTheDocument(int statusCode)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { ["GET /_tasks/node:1"] = GetTaskResponse(RejectedDocuments) };
        elasticsearch["POST /new-error/_doc"] = (statusCode, elasticsearch["POST /new-error/_doc"].Body);
        var log = new TestLogger(o => o.DefaultLogLevel = LogLevel.Trace);

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer(log.CreateLogger("test")).ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains(log.LogEntries, l => l.Message.Contains("/new-error/_doc"));
        Assert.DoesNotContain(log.LogEntries, l => $"{l} {l.Exception}".Contains("confidential"));
    }
}
