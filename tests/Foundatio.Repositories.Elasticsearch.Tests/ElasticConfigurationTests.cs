using System;
using System.Threading.Tasks;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Xunit;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticConfigurationTests(ITestOutputHelper output) : TestWithLoggingBase(output)
{
    [Fact]
    public async Task ConfigureIndexesAsync_WhenAStoppedInstanceStillHoldsTheLock_ConfiguresAfterOneMinute()
    {
        // Arrange: the lock never expires during the test, so the indexes can only be configured without it
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var cache = new InMemoryCacheClient(new InMemoryCacheClientOptions { TimeProvider = timeProvider, LoggerFactory = Log });
        using var messageBus = new InMemoryMessageBus(new InMemoryMessageBusOptions { TimeProvider = timeProvider, LoggerFactory = Log });
        using var configuration = new ElasticConfiguration(cacheClient: cache, messageBus: messageBus, timeProvider: timeProvider, loggerFactory: Log);
        var index = new RecordingIndex(configuration);
        configuration.AddIndex(index);
        var stoppedInstance = new CacheLockProvider(cache, messageBus, timeProvider, loggerFactory: Log);
        Assert.NotNull(await stoppedInstance.TryAcquireAsync(ElasticConfiguration.ConfigureIndexesResourceName, TimeSpan.FromDays(36500), TimeSpan.Zero));
        var startedUtc = timeProvider.GetUtcNow();

        // Act
        var configureTask = configuration.ConfigureIndexesAsync();
        while (!configureTask.IsCompleted)
        {
            TestContext.Current.CancellationToken.ThrowIfCancellationRequested();
            timeProvider.Advance(TimeSpan.FromSeconds(1));
            await Task.Yield();
        }

        await configureTask;

        // Assert
        Assert.NotNull(index.ConfiguredUtc);
        Assert.True(index.ConfiguredUtc - startedUtc >= TimeSpan.FromMinutes(1));
    }

    private sealed class RecordingIndex(IElasticConfiguration configuration) : Elasticsearch.Configuration.Index(configuration, "recording")
    {
        public DateTimeOffset? ConfiguredUtc { get; private set; }

        public override Task ConfigureAsync()
        {
            ConfiguredUtc = Configuration.TimeProvider.GetUtcNow();
            return Task.CompletedTask;
        }

        public override Task MaintainAsync(bool includeOptionalTasks = true) => Task.CompletedTask;
    }
}
