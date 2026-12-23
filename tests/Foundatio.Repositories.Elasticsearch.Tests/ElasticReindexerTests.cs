using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Serializer;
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
    [InlineData(10)]
    [InlineData(100)]
    public void GetStatusRetryDelay_WhenExponentialDelayFarExceedsMax_IsAlwaysCapped(int failedAttempts)
    {
        // Arrange
        // Nominal delay here is so far beyond the cap that even the lowest end of the jitter range
        // (0.75x) still exceeds it, so the result is deterministically capped at exactly 30s.
        var expectedDelay = TimeSpan.FromSeconds(30);

        for (int i = 0; i < 25; i++)
        {
            // Act
            var delay = ElasticReindexer.GetStatusRetryDelay(failedAttempts);

            // Assert
            Assert.Equal(expectedDelay, delay);
        }
    }

    [Fact]
    public void GetStatusRetryDelay_WhenExponentialDelayNearMax_IsCappedButMayVary()
    {
        // Arrange
        // At 6 failed attempts the nominal delay (32s) is close enough to the 30s cap that jitter's
        // lower bound (24s) can fall under it, so the result isn't always exactly 30s - just never over it.
        const int failedAttempts = 6;

        for (int i = 0; i < 25; i++)
        {
            // Act
            var delay = ElasticReindexer.GetStatusRetryDelay(failedAttempts);

            // Assert
            Assert.InRange(delay, TimeSpan.FromSeconds(24), TimeSpan.FromSeconds(30));
        }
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
    [InlineData("GET /old/_alias", 500, "{}")]
    [InlineData("GET /_tasks", 403, "{}")]
    [InlineData("GET /_tasks", 200, """{ "nodes": {}, "node_failures": [{ "type": "failed_node_exception", "reason": "Failed node [a]" }] }""")]
    [InlineData("POST /old/_refresh", 200, """{ "_shards": { "total": 2, "successful": 1, "failed": 1 } }""")]
    [InlineData("POST /_reindex", 429, "{}")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [], "canceled": "by user request" } }""")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 10, "failures": [], "timed_out": true } }""")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 0, "failures": [], "canceled": "by user request" } }""")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}} }""")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "error": { "type": "index_not_found_exception", "reason": "no such index [old]" } }""")]
    public async Task ReindexAsync_WhenACompleteCopyIsNotConfirmed_DoesNotMoveTheAlias(string request, int statusCode, string body)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { [request] = (statusCode, body) };

        // Act
        await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.DoesNotContain("POST /_aliases", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("new")]
    [InlineData("old")]
    [InlineData("other")]
    public async Task ReindexAsync_WhenTheAliasResponseIsLost_OnlyContinuesIfTheNewIndexHasTheAlias(string aliasedIndex)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch["POST /_aliases"] = (502, "{}");
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /_aliases" || aliasedIndex is "old")
                return;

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
            await Assert.ThrowsAsync<ReindexIncompleteException>(() => reindex);

        Assert.Equal(aliasedIndex is "new", elasticsearch.Requests.Contains("DELETE /old"));
    }

    [Fact]
    public async Task ReindexAsync_WhenItIsUnknownWhetherTheAliasMoved_SaysSo()
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = request =>
        {
            if (request is not "POST /new/_count")
                return;

            elasticsearch["POST /_aliases"] = (503, "{}");
            elasticsearch["GET /_alias/alias"] = (503, "{}");
            elasticsearch["GET /new/_alias"] = (503, "{}");
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("the aliases may have moved", ex.Reason);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("GET /_tasks")]
    [InlineData("POST /old/_refresh")]
    [InlineData("POST /_reindex")]
    public async Task ReindexAsync_WhenTheLastPassCannotStartAtFirst_TriesAgain(string request)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        var response = elasticsearch[request];
        elasticsearch.OnRequest = current =>
        {
            if (current is "POST /_aliases")
                elasticsearch[request] = (429, "{}");
            else if (current == request)
                elasticsearch[request] = response;
        };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Contains("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("POST /_reindex", 500, "{}")]
    [InlineData("GET /_tasks/node:1", 200, $$"""{ "completed": true, "task": {{StubElasticsearch.Task}}, "response": { "total": 10, "created": 4, "failures": [] } }""")]
    public async Task ReindexAsync_WhenTheLastPassFails_ThrowsAndKeepsTheOldIndex(string request, int statusCode, string body)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch();
        elasticsearch.OnRequest = current =>
        {
            if (current is "POST /_aliases")
                elasticsearch[request] = (statusCode, body);
        };

        // Act
        var ex = await Assert.ThrowsAsync<ReindexIncompleteException>(() => elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem));

        // Assert
        Assert.Contains("the aliases have moved", ex.Reason);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }

    [Theory]
    [InlineData("GET /old/_stats", 403, "{}")]
    [InlineData("POST /old/_count", 503, "{}")]
    [InlineData("POST /new/_count", 200, """{ "count": 9, "_shards": { "total": 1, "successful": 1, "failed": 0 } }""")]
    public async Task ReindexAsync_WhenACompleteCopyIsNotConfirmedAfterTheAliasMoved_KeepsTheOldIndex(string request, int statusCode, string body)
    {
        // Arrange
        var elasticsearch = new StubElasticsearch { [request] = (statusCode, body) };

        // Act
        await elasticsearch.CreateReindexer().ReindexAsync(StubElasticsearch.WorkItem);

        // Assert
        Assert.Contains("POST /_aliases", elasticsearch.Requests);
        Assert.DoesNotContain("DELETE /old", elasticsearch.Requests);
    }
}
