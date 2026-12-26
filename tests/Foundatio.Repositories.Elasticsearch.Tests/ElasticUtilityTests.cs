using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Xunit;
using Xunit;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticUtilityTests : TestWithLoggingBase
{
    public ElasticUtilityTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    // Guard, passes without the change.
    [InlineData("SUCCESS", true)]
    [InlineData("PARTIAL", false)]
    [InlineData("FAILED", false)]
    [InlineData("MISSING", false)]
    // Guard, passes without the change: the snapshot does not end within two hours.
    [InlineData("IN_PROGRESS", false)]
    public async Task CreateSnapshotAsync_WhenSnapshotEnds_ReturnsWhetherItSucceeded(string state, bool expected)
    {
        // Arrange
        var utility = CreateUtility(new SnapshotRepository("IN_PROGRESS", state).Respond);

        // Act
        bool succeeded = await utility.CreateSnapshotAsync(new CreateSnapshotOptions { Repository = "data", Name = "backup" });

        // Assert
        Assert.Equal(expected, succeeded);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CreateSnapshotAsync_WhenOneStateRequestFails_KeepsWaiting(bool throwExceptions)
    {
        // Arrange
        var repository = new SnapshotRepository("IN_PROGRESS", "IN_PROGRESS", "SUCCESS") { FailingStateRequest = 2 };
        var utility = CreateUtility(repository.Respond, throwExceptions);

        // Act
        bool succeeded = await utility.CreateSnapshotAsync(new CreateSnapshotOptions { Repository = "data", Name = "backup" });

        // Assert
        Assert.True(succeeded);
        Assert.True(repository.ReportedLastState);
    }

    [Theory]
    // Guard, passes without the change.
    [InlineData(""" "response":{"updated":1,"failures":[]} """, true)]
    [InlineData(""" "error":{"type":"script_exception","reason":"runtime error"} """, false)]
    [InlineData(""" "response":{"updated":0,"failures":[{"index":"employees","id":"1","cause":{"type":"version_conflict_engine_exception","reason":"version conflict"},"status":409}]} """, false)]
    [InlineData(""" "response":{"updated":0,"canceled":"by user request","failures":[]} """, false)]
    public async Task WaitForTaskAsync_WhenTaskEnds_ReturnsWhetherItSucceeded(string outcome, bool expected)
    {
        // Arrange
        var utility = CreateUtility(_ => (HttpStatusCode.OK, $$$"""
            {
                "completed":true,
                "task":{"node":"node","id":1,"type":"transport","action":"indices:data/write/update/byquery","start_time_in_millis":1,"running_time_in_nanos":1,"cancellable":true,"headers":{}},
                {{{outcome}}}
            }
            """));

        // Act
        bool succeeded = await utility.WaitForTaskAsync("node:1");

        // Assert
        Assert.Equal(expected, succeeded);
    }

    private ElasticUtility CreateUtility(Func<HttpRequestMessage, (HttpStatusCode StatusCode, string Content)> respond, bool throwExceptions = false)
    {
        var settings = new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://localhost")), new HttpRequestInvoker((_, _) => new StubHandler(respond)));
        return new ElasticUtility(new ElasticsearchClient(settings.ThrowExceptions(throwExceptions)), new SkippingTimeProvider(), _logger);
    }

    /// <summary>A clock on which every delay ends at once and moves the time forward by its length.</summary>
    private sealed class SkippingTimeProvider : TimeProvider
    {
        private long _utcTicks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (dueTime <= TimeSpan.Zero)
                return base.CreateTimer(callback, state, dueTime, period);

            Interlocked.Add(ref _utcTicks, dueTime.Ticks);
            return base.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    private sealed class StubHandler(Func<HttpRequestMessage, (HttpStatusCode StatusCode, string Content)> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var (statusCode, content) = respond(request);
            var response = new HttpResponseMessage(statusCode)
            {
                RequestMessage = request,
                Content = new StringContent(content, Encoding.UTF8, "application/json")
            };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return Task.FromResult(response);
        }
    }

    /// <summary>
    /// A repository named "data" that is empty until the snapshot "backup" is created. It then reports the given
    /// states one after another and keeps reporting the last one.
    /// </summary>
    private sealed class SnapshotRepository(params string[] states)
    {
        private bool _isCreated;
        private int _stateRequests;

        /// <summary>The number of the state request, starting at 1, that fails before it reaches Elasticsearch.</summary>
        public int FailingStateRequest { get; init; }

        public bool ReportedLastState { get; private set; }

        public (HttpStatusCode StatusCode, string Content) Respond(HttpRequestMessage request)
        {
            if (request.Method == HttpMethod.Put)
            {
                _isCreated = true;
                return (HttpStatusCode.OK, """{"accepted":true}""");
            }

            string path = request.RequestUri!.AbsolutePath;
            if (path is "/_snapshot/data")
                return (HttpStatusCode.OK, """{"data":{"type":"fs","settings":{"location":"data"}}}""");

            if (path is "/_tasks")
                return (HttpStatusCode.OK, """{"nodes":{}}""");

            if (!_isCreated)
                return (HttpStatusCode.OK, """{"snapshots":[],"total":0,"remaining":0}""");

            int requestNumber = ++_stateRequests;
            if (requestNumber == FailingStateRequest)
                throw new HttpRequestException("Connection refused");

            ReportedLastState |= requestNumber >= states.Length;
            string state = states[Math.Min(requestNumber, states.Length) - 1];
            if (state is not "MISSING")
                return (HttpStatusCode.OK, $$"""{"snapshots":[{"snapshot":"backup","uuid":"1","state":"{{state}}"}],"total":1,"remaining":0}""");

            // A request for the snapshot by name fails, a listing leaves it out.
            return path.EndsWith("/backup", StringComparison.Ordinal)
                ? (HttpStatusCode.NotFound, """{"error":{"type":"snapshot_missing_exception","reason":"[data:backup] is missing"},"status":404}""")
                : (HttpStatusCode.OK, """{"snapshots":[],"total":0,"remaining":0}""");
        }
    }
}
