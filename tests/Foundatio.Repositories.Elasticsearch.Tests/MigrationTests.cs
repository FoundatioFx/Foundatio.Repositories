using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class MigrationTests : ElasticRepositoryTestBase
{
    private readonly FakeTimeProvider _timeProvider = new(DateTimeOffset.UtcNow);
    private MigrationIndex _migrationIndex = null!;
    private MigrationManager _migrationManager = null!;
    private MigrationStateRepository _migrationStateRepository = null!;
    private LockCacheClient _lockCache = null!;
    private ILockProvider _lockProvider = null!;
    private IServiceProvider _serviceProvider = null!;

    public MigrationTests(ITestOutputHelper output) : base(output)
    {
        Log.SetLogLevel<MigrationStateRepository>(LogLevel.Trace);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        _migrationIndex = new MigrationIndex(_configuration);
        await _migrationIndex.DeleteAsync();
        await _migrationIndex.ConfigureAsync();

        _lockCache = new LockCacheClient(_timeProvider);
        var messageBus = new InMemoryMessageBus();
        _lockProvider = new CacheLockProvider(_lockCache, messageBus, Log);
        _migrationStateRepository = new MigrationStateRepository(_migrationIndex);

        var serviceCollection = new ServiceCollection();
        serviceCollection.AddSingleton<TimeProvider>(_timeProvider);
        serviceCollection.AddSingleton<VersionedWithoutVersionMigration>();
        serviceCollection.AddSingleton<Version1Migration>();
        serviceCollection.AddSingleton<Version2Migration>();
        serviceCollection.AddSingleton<Version3Migration>();
        serviceCollection.AddSingleton<FailingMigration>();
        serviceCollection.AddSingleton<FailingResumableMigration>();
        serviceCollection.AddSingleton<RepeatableMigration>();
        _serviceProvider = serviceCollection.BuildServiceProvider();
        _migrationManager = new MigrationManager(_serviceProvider, _migrationStateRepository, _lockProvider, Log);
    }

    [Fact]
    public async Task WillIgnoreVersionedMigrationWithoutVersion()
    {
        _migrationManager.AddMigration<VersionedWithoutVersionMigration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Empty(migrationStatus.PendingMigrations);
        Assert.False(migrationStatus.NeedsMigration);
    }

    [Fact]
    public async Task WillSetVersionToLatestIfNoMigrationsRun()
    {
        // no existing migrations, should add doc with latest version
        _migrationManager.AddMigration<Version3Migration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Empty(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(3, migrationStatus.CurrentVersion);

        Assert.Equal(MigrationResult.Success, await _migrationManager.RunMigrationsAsync(TestCancellationToken));
        Assert.False((await _migrationManager.GetMigrationStatus()).NeedsMigration);

        await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

        var migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Single(migrations.Documents);
        var migrationState = migrations.Documents.First();
        Assert.Equal("3", migrationState.Id);
        Assert.Equal(MigrationType.Versioned, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.NotEqual(DateTime.MinValue, migrationState.CompletedUtc);
        Assert.Null(migrationState.ErrorMessage);
    }

    [Fact]
    public async Task CanRunPendingMigration()
    {
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });

        _migrationManager.AddMigration<Version3Migration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Single(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Success, result);

        await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

        var migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        var migrationState = migrations.Documents.First(d => d.Id == "3");
        Assert.Equal("3", migrationState.Id);
        Assert.Equal(MigrationType.Versioned, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.NotEqual(DateTime.MinValue, migrationState.CompletedUtc);
        Assert.Null(migrationState.ErrorMessage);
    }

    [Fact]
    public async Task CanRunRepeatableMigration()
    {
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });

        _migrationManager.AddMigration<RepeatableMigration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Single(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Success, result);

        await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

        var migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        var migrationState = migrations.Documents.FirstOrDefault(d => d.Id == typeof(RepeatableMigration).FullName);
        Assert.NotNull(migrationState);
        Assert.Equal(MigrationType.Repeatable, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.NotEqual(DateTime.MinValue, migrationState.CompletedUtc);
        Assert.Equal(0, migrationState.Version);
        Assert.Null(migrationState.ErrorMessage);

        migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Empty(migrationStatus.PendingMigrations);
        Assert.False(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Success, result);

        var repeatableMigration = _serviceProvider.GetRequiredService<RepeatableMigration>();
        repeatableMigration.SetVersion(1);

        migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Single(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Success, result);

        migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        migrationState = migrations.Documents.FirstOrDefault(d => d.Id == typeof(RepeatableMigration).FullName);
        Assert.NotNull(migrationState);
        Assert.Equal(MigrationType.Repeatable, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.NotEqual(DateTime.MinValue, migrationState.CompletedUtc);
        Assert.Equal(1, migrationState.Version);
        Assert.Null(migrationState.ErrorMessage);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunMigrationsAsync_OnFreshStore_RunsRepeatableMigrations(bool hasVersionedMigration)
    {
        // Arrange
        var versioned = new CallbackMigration(MigrationType.Versioned, 3, () => Task.CompletedTask);
        if (hasVersionedMigration)
            _migrationManager.Migrations.Add(versioned);
        var repeatable = new CallbackMigration(MigrationType.Repeatable, null, () => Task.CompletedTask);
        _migrationManager.Migrations.Add(repeatable);

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(1, repeatable.Runs);
        Assert.Equal(0, versioned.Runs);
        var status = await _migrationManager.GetMigrationStatus();
        Assert.Empty(status.PendingMigrations);
        Assert.Equal(hasVersionedMigration ? 3 : -1, status.CurrentVersion);
    }

    [Fact]
    public async Task CanHandleFailingMigration()
    {
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });

        _migrationManager.AddMigration<FailingMigration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Single(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Failed, result);

        var failingMigration = _serviceProvider.GetRequiredService<FailingMigration>();
        Assert.Equal(1, failingMigration.Attempts);

        await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

        var migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        var migrationState = migrations.Documents.FirstOrDefault(d => d.Id == "3");
        Assert.NotNull(migrationState);
        Assert.Equal(MigrationType.Versioned, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.Null(migrationState.CompletedUtc);
        Assert.Equal("Boom", migrationState.ErrorMessage);
    }

    [Fact]
    public async Task RunMigrationsAsync_WithMultipleMigrations_LogsEachMigrationWithinItsOwnScope()
    {
        // Arrange
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });
        _migrationManager.AddMigration<Version3Migration>();
        _migrationManager.AddMigration<RepeatableMigration>();

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        string repeatableId = typeof(RepeatableMigration).FullName!;
        foreach (string action in new[] { "Starting", "Completed" })
        {
            var versioned = GetScope($"{action} migration 3");
            Assert.Equal("3", versioned["MigrationId"]);
            Assert.Equal(MigrationType.Versioned, versioned["MigrationType"]);
            Assert.Equal(3, versioned["MigrationVersion"]);

            var repeatable = GetScope($"{action} migration {repeatableId}");
            Assert.Equal(repeatableId, repeatable["MigrationId"]);
            Assert.Equal(MigrationType.Repeatable, repeatable["MigrationType"]);
            Assert.False(repeatable.ContainsProperty("MigrationVersion"));
        }
    }

    [Fact]
    public async Task ElasticMigrationJob_WithMultipleIndexes_ScopesParallelWorkToEachIndex()
    {
        // Arrange
        using var configuration = new ElasticConfiguration(loggerFactory: Log);
        configuration.AddIndex(new LoggingIndex(configuration, "first"));
        configuration.AddIndex(new LoggingIndex(configuration, "second"));
        _migrationManager.AddMigration<Version1Migration>();

        // Act
        var result = await new TestMigrationJob(_migrationManager, configuration, Log).RunAsync(TestCancellationToken);

        // Assert
        Assert.True(result.IsSuccess);
        foreach (string name in new[] { "first", "second" })
        {
            Assert.Equal(name, GetScope($"Configuring index {name}")["IndexName"]);
            Assert.Equal(name, GetScope($"Reindexing index {name}")["IndexName"]);
        }
    }

    private LogState GetScope(string message)
    {
        var entry = Assert.Single(Log.LogEntries, e => e.Message.StartsWith(message, StringComparison.Ordinal));
        return Assert.IsType<LogState>(Assert.Single(entry.Scopes));
    }

    [Fact]
    public async Task WillRetryFailingMigration()
    {
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });

        _migrationManager.AddMigration<FailingResumableMigration>();

        var migrationStatus = await _migrationManager.GetMigrationStatus();
        Assert.Single(migrationStatus.PendingMigrations);
        Assert.True(migrationStatus.NeedsMigration);
        Assert.Equal(1, migrationStatus.CurrentVersion);

        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Failed, result);

        var failingMigration = _serviceProvider.GetRequiredService<FailingResumableMigration>();
        Assert.Equal(3, failingMigration.Attempts);
        Assert.Equal("3", GetScope("Retrying 2nd attempt")["MigrationId"]);
        Assert.Equal("3", GetScope("Failed running migration 3")["MigrationId"]);

        await _client.Indices.RefreshAsync(cancellationToken: TestCancellationToken);

        var migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        var migrationState = migrations.Documents.FirstOrDefault(d => d.Id == "3");
        Assert.NotNull(migrationState);
        Assert.Equal(MigrationType.VersionedAndResumable, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.Null(migrationState.CompletedUtc);
        Assert.Equal("Boom", migrationState.ErrorMessage);

        // try again, should pass this time
        result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        Assert.Equal(MigrationResult.Success, result);

        migrations = await _migrationStateRepository.GetAllAsync();
        Assert.Equal(2, migrations.Documents.Count);
        migrationState = migrations.Documents.FirstOrDefault(d => d.Id == "3");
        Assert.NotNull(migrationState);
        Assert.Equal(MigrationType.VersionedAndResumable, migrationState.MigrationType);
        Assert.NotEqual(DateTime.MinValue, migrationState.StartedUtc);
        Assert.NotNull(migrationState.CompletedUtc);
        Assert.Null(migrationState.ErrorMessage);
    }

    [Fact]
    public async Task GetMigrationStatus_WithRegisteredMigrationsOnNewStore_LeavesTheWriteToTheLockedRun()
    {
        // Arrange
        var manager = CreateManager(services => services.AddSingleton<IMigration, Version3Migration>());
        var lockedWrites = new List<bool>();
        using var subscription = _migrationStateRepository.DocumentsChanging.AddHandler(async (_, _) => lockedWrites.Add(await _lockProvider.IsLockedAsync(MigrationLockName)));

        // Act
        var status = await manager.GetMigrationStatus();
        int writesByStatus = lockedWrites.Count;
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(3, status.CurrentVersion);
        Assert.True(status.NeedsMigration);
        Assert.Equal(0, writesByStatus);
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal([true], lockedWrites);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("3"))?.CompletedUtc);
    }

    [Fact]
    public async Task RunMigrationsAsync_OnNewStoreAfterGettingStatus_RunsRepeatableMigrations()
    {
        // Arrange
        var repeatable = new RepeatableMigration();
        var manager = CreateManager(services => services
            .AddSingleton<IMigration, Version3Migration>()
            .AddSingleton<IMigration>(repeatable));
        await manager.GetMigrationStatus();

        // Act
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(1, repeatable.Runs);
        Assert.False((await manager.GetMigrationStatus()).NeedsMigration);
    }

    [Fact]
    public async Task RunMigrationsAsync_WithAddedMigrationAndBrokenRegistration_RunsTheAddedMigration()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        var manager = CreateManager(services => services.AddSingleton<IMigration>(_ => throw new ApplicationException("Boom")));
        var migration = new CallbackMigration(MigrationType.Versioned, 2, () => Task.CompletedTask);
        manager.Migrations.Add(migration);

        // Act
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(1, migration.Runs);
    }

    [Fact]
    public async Task RunMigrationsAsync_WithRegisteredMigrations_RunsEachOnce()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        var second = new CallbackMigration(MigrationType.Versioned, 2, () => Task.CompletedTask);
        var third = new CallbackMigration(MigrationType.Versioned, 3, () => Task.CompletedTask);
        var repeatable = new CallbackMigration(MigrationType.Repeatable, 3, () => Task.CompletedTask);
        var manager = CreateManager(services => services
            .AddSingleton<IMigration>(third)
            .AddSingleton<IMigration>(second)
            .AddSingleton<IMigration>(second)
            .AddSingleton<IMigration>(repeatable)
            .AddSingleton<IMigration>(repeatable));

        // Act
        var status = await manager.GetMigrationStatus();
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal([second, third, repeatable], status.PendingMigrations.Select(m => m.Migration));
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal((1, 1, 1), (second.Runs, third.Runs, repeatable.Runs));
        Assert.False((await manager.GetMigrationStatus()).NeedsMigration);
        Assert.Single(Log.LogEntries, e => e.LogLevel is LogLevel.Warning && e.Message.Contains(nameof(Version1Migration)));
    }

    [Fact]
    public async Task RunMigrationsAsync_WithMigrationsRegisteredByTheirOwnType_FindsAndRunsThem()
    {
        // Arrange: a scan needs every migration in this assembly to be registered with a different version
        var repeatable = new RepeatableMigration();
        var manager = CreateManager(services => services
            .AddSingleton<VersionedWithoutVersionMigration>()
            .AddSingleton<Version1Migration>()
            .AddSingleton<Version2Migration>()
            .AddSingleton<Version3Migration>()
            .AddSingleton(new FailingMigration(4))
            .AddSingleton(new FailingResumableMigration(5))
            .AddSingleton(new CallbackMigration(MigrationType.Repeatable, null, () => Task.CompletedTask))
            .AddSingleton(repeatable));

        // Act
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(8, manager.Migrations.Count);
        Assert.Equal(5, (await manager.GetMigrationStatus()).CurrentVersion);
        Assert.Equal(1, repeatable.Runs);
    }

    [Fact]
    public async Task RunMigrationsAsync_WhenMigrationIsAddedAfterGettingStatus_OnlyRunsTheAddedMigration()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        var manager = CreateManager(services => services
            .AddSingleton<Version2Migration>()
            .AddSingleton<IMigration, Version2Migration>()
            .AddSingleton<IMigration, Version3Migration>());
        Assert.Equal(2, (await manager.GetMigrationStatus()).PendingMigrations.Count);

        // Act
        manager.AddMigration<Version2Migration>();
        var result = await manager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
        Assert.Null(await _migrationStateRepository.GetByIdAsync("3"));

        Assert.False((await manager.GetMigrationStatus()).NeedsMigration);
        var warning = Assert.Single(Log.LogEntries, e => e.LogLevel is LogLevel.Warning && e.Message.Contains(nameof(Version3Migration)));
        Assert.DoesNotContain(nameof(Version2Migration), warning.Message);
    }

    [Fact]
    public async Task GetMigrationStatus_WithDisabledMigrationRegisteredByItsOwnType_ChecksItOnce()
    {
        // Arrange
        int created = 0;
        var manager = CreateManager(services => services
            .AddSingleton<IMigration, Version3Migration>()
            .AddTransient(_ =>
            {
                created++;
                return new VersionedWithoutVersionMigration();
            }));

        // Act
        var status = await manager.GetMigrationStatus();
        await manager.GetMigrationStatus();

        // Assert
        Assert.Equal(3, status.CurrentVersion);
        Assert.Equal(1, created);
    }

    [Fact]
    public async Task RunMigrationsAsync_WhenAnotherRunnerHoldsTheLock_ReturnsUnableToAcquireLock()
    {
        // Arrange
        await using var otherRunner = await _lockProvider.AcquireAsync(MigrationLockName, cancellationToken: TestCancellationToken);
        var migration = new CallbackMigration(MigrationType.Versioned, 2, () => Task.CompletedTask);
        _migrationManager.Migrations.Add(migration);

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.UnableToAcquireLock, result);
        Assert.Equal(0, migration.Runs);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunMigrationsAsync_WhenLockIsLostDuringMigration_PreservesTheNextRunnersState(bool migrationFails)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        var nextRunner = new MigrationManager(_serviceProvider, _migrationStateRepository, _lockProvider, Log);
        nextRunner.Migrations.Add(new CallbackMigration(MigrationType.VersionedAndResumable, 2, () => Task.CompletedTask));

        MigrationState? nextRunnerState = null;
        var migration = new CallbackMigration(MigrationType.VersionedAndResumable, 2, async () =>
        {
            await _lockProvider.ReleaseAsync(MigrationLockName);
            _timeProvider.Advance(TimeSpan.FromSeconds(1));
            Assert.Equal(MigrationResult.Success, await nextRunner.RunMigrationsAsync(TestCancellationToken));
            nextRunnerState = await _migrationStateRepository.GetByIdAsync("2");

            if (migrationFails)
                throw new ApplicationException("Boom");
        });
        _migrationManager.Migrations.Add(migration);
        _migrationManager.AddMigration<Version3Migration>();

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Failed, result);
        Assert.Equal(1, migration.Runs);
        var state = await _migrationStateRepository.GetByIdAsync("2");
        Assert.NotNull(state?.CompletedUtc);
        Assert.Equal(nextRunnerState?.CompletedUtc, state.CompletedUtc);
        Assert.Null(state.ErrorMessage);
        Assert.Null(await _migrationStateRepository.GetByIdAsync("3"));
        Assert.Equal(migrationFails, Log.LogEntries.Any(e => e.Exception is ApplicationException));
    }

    [Fact]
    public async Task RunMigrationsAsync_WhenLockIsLostAfterMigrationCompletes_DoesNotStartTheNextMigration()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        _migrationManager.AddMigration<Version2Migration>();
        _migrationManager.AddMigration<Version3Migration>();
        using var subscription = _migrationStateRepository.DocumentsSaved.AddHandler(async (_, _) => await TakeLockFromRunnerAsync());

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Failed, result);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
        Assert.Null(await _migrationStateRepository.GetByIdAsync("3"));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(2)]
    public async Task RunMigrationsAsync_WhenLockIsLostDuringRepeatableMigration_RunsItAgain(int? revision)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        ILock? otherRunner = null;
        var migration = new CallbackMigration(MigrationType.Repeatable, revision, async () => otherRunner ??= await TakeLockFromRunnerAsync());
        if (revision.HasValue)
            await AddCompletedStateAsync(migration.GetId()!, MigrationType.Repeatable);
        _migrationManager.Migrations.Add(migration);

        // Act
        var interruptedResult = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        await otherRunner!.ReleaseAsync();
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Failed, interruptedResult);
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(2, migration.Runs);
        Assert.Empty((await _migrationManager.GetMigrationStatus()).PendingMigrations);
    }

    [Theory]
    [InlineData(MigrationType.Versioned)]
    [InlineData(MigrationType.VersionedAndResumable)]
    public async Task RunMigrationsAsync_WhenMigrationOutlivesTheLockDuration_RecordsItAsCompleted(MigrationType type)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        _migrationManager.Migrations.Add(new CallbackMigration(type, 2, async context =>
        {
            for (int i = 0; i < 4; i++)
            {
                int renewals = context.Lock.RenewalCount;
                await AdvanceTimeAsync(TimeSpan.FromMinutes(10), () => context.Lock.RenewalCount > renewals);
            }
        }));

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
    }

    [Theory]
    [InlineData(MigrationType.Versioned, false)]
    [InlineData(MigrationType.Versioned, true)]
    [InlineData(MigrationType.VersionedAndResumable, false)]
    [InlineData(MigrationType.VersionedAndResumable, true)]
    public async Task RunMigrationsAsync_WhenAnotherRunnerTakesTheLock_StopsTheMigration(MigrationType type, bool throwOnCancellation)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        bool stopped = false;
        var migration = new CallbackMigration(type, 2, async context =>
        {
            var otherRunner = await TakeLockFromRunnerAsync();
            await AdvanceTimeAsync(TimeSpan.FromMinutes(1), () => context.CancellationToken.IsCancellationRequested);
            stopped = context.CancellationToken.IsCancellationRequested;
            await otherRunner.ReleaseAsync();

            if (throwOnCancellation)
                context.CancellationToken.ThrowIfCancellationRequested();
        });
        _migrationManager.Migrations.Add(migration);
        _migrationManager.AddMigration<Version3Migration>();

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.True(stopped);
        Assert.Equal(MigrationResult.Failed, result);
        Assert.Equal(1, migration.Runs);
        var state = await _migrationStateRepository.GetByIdAsync("2");
        Assert.NotNull(state);
        Assert.Null(state.CompletedUtc);
        Assert.Null(state.ErrorMessage);
        Assert.Null(await _migrationStateRepository.GetByIdAsync("3"));
        Assert.Single(Log.LogEntries, e => e.Message.StartsWith("Lost the migration lock, stopping at migration 2"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunMigrationsAsync_WhenLockExpiresAndNobodyTakesIt_RecordsItAsCompleted(bool noticedDuringMigration)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        _migrationManager.Migrations.Add(new CallbackMigration(MigrationType.Versioned, 2, async context =>
        {
            string expiredLockId = context.Lock.LockId;
            await _lockProvider.ReleaseAsync(MigrationLockName);
            if (!noticedDuringMigration)
                return;

            await AdvanceTimeAsync(TimeSpan.FromMinutes(1), () => context.Lock.LockId != expiredLockId);
            await context.Lock.RenewAsync();
            context.CancellationToken.ThrowIfCancellationRequested();
        }));
        _migrationManager.AddMigration<Version3Migration>();

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("3"))?.CompletedUtc);
        Assert.False(await _lockProvider.IsLockedAsync(MigrationLockName));
    }

    [Fact]
    public async Task RunMigrationsAsync_WhenAnotherRunnerCannotResumeTheMigration_RecordsItAsCompleted()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        MigrationResult? otherResult = null;
        _migrationManager.Migrations.Add(new CallbackMigration(MigrationType.Versioned, 2, async () =>
        {
            await _lockProvider.ReleaseAsync(MigrationLockName);
            otherResult = await _migrationManager.RunMigrationsAsync(TestCancellationToken);
        }));

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Failed, otherResult);
        Assert.Equal(MigrationResult.Success, result);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
    }

    [Theory]
    [InlineData(10, MigrationResult.Success)]
    [InlineData(29.5, MigrationResult.Failed)]
    public async Task RunMigrationsAsync_WhenLockCacheIsUnreachable_FailsOnlyWhenTheLockIsAboutToExpire(double outageMinutes, MigrationResult expectedResult)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        _migrationManager.Migrations.Add(new CallbackMigration(MigrationType.Versioned, 2, async context =>
        {
            _lockCache.IsUnreachable = true;
            await AdvanceTimeAsync(TimeSpan.FromMinutes(outageMinutes), () => Log.LogEntries.Any(e => e.Message.Contains("the migration lock")));
        }));

        // Act
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(expectedResult, result);
        var state = await _migrationStateRepository.GetByIdAsync("2");
        Assert.NotNull(state);
        Assert.Equal(expectedResult is MigrationResult.Success, state.CompletedUtc.HasValue);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ElasticMigrationJob_WithPendingMigration_ReindexesOnlyWhenItSucceeds(bool migrationFails)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        _migrationManager.Migrations.Add(new CallbackMigration(MigrationType.Versioned, 2, () => migrationFails ? Task.FromException(new ApplicationException("Boom")) : Task.CompletedTask));

        using var configuration = new MigrationJobConfiguration(_client);
        var index = await AddOutdatedIndexAsync(configuration);

        // Act
        var result = await new TestMigrationJob(_migrationManager, configuration).RunAsync(TestCancellationToken);

        // Assert
        Assert.Equal(!migrationFails, result.IsSuccess);
        Assert.Equal(migrationFails ? 1 : 2, await index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task RunMigrationsAsync_WhenCancelledBeforeMigrationRuns_DoesNotRecordItAsCompleted()
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        using var subscription = _migrationStateRepository.DocumentsAdded.AddHandler((_, _) => cancellation.CancelAsync());
        var migration = new CallbackMigration(MigrationType.VersionedAndResumable, 2, () => Task.CompletedTask);
        _migrationManager.Migrations.Add(migration);

        // Act
        var result = await _migrationManager.RunMigrationsAsync(cancellation.Token);

        // Assert
        Assert.Equal(MigrationResult.Cancelled, result);
        Assert.Equal(0, migration.Runs);
        Assert.Null((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunMigrationsAsync_WhenMigrationStopsOnCancellation_RunsItAgain(bool throwOnCancellation)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var migration = new CallbackMigration(MigrationType.VersionedAndResumable, 2, async () =>
        {
            if (cancellation.IsCancellationRequested)
                return;

            await cancellation.CancelAsync();
            if (throwOnCancellation)
                cancellation.Token.ThrowIfCancellationRequested();
        });
        _migrationManager.Migrations.Add(migration);

        // Act
        var cancelledResult = await _migrationManager.RunMigrationsAsync(cancellation.Token);
        var cancelledState = await _migrationStateRepository.GetByIdAsync("2");
        var result = await _migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Cancelled, cancelledResult);
        Assert.NotNull(cancelledState);
        Assert.Null(cancelledState.CompletedUtc);
        Assert.Null(cancelledState.ErrorMessage);
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(2, migration.Runs);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunMigrationsAsync_WhenCancelledDuringVersionedMigration_FinishesItBeforeStopping(bool throwOnCancellation)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        int batches = 0;
        _migrationManager.Migrations.Add(new CallbackMigration(MigrationType.Versioned, 2, async context =>
        {
            while (batches < 3 && !context.CancellationToken.IsCancellationRequested)
            {
                batches++;
                await cancellation.CancelAsync();
                if (throwOnCancellation)
                    context.CancellationToken.ThrowIfCancellationRequested();
            }
        }));
        _migrationManager.AddMigration<Version3Migration>();

        // Act
        var result = await _migrationManager.RunMigrationsAsync(cancellation.Token);

        // Assert
        Assert.Equal(MigrationResult.Cancelled, result);
        Assert.Equal(3, batches);
        Assert.NotNull((await _migrationStateRepository.GetByIdAsync("2"))?.CompletedUtc);
        Assert.Null(await _migrationStateRepository.GetByIdAsync("3"));
    }

    [Theory]
    [InlineData(MigrationType.Versioned)]
    [InlineData(MigrationType.VersionedAndResumable)]
    public async Task ElasticMigrationJob_WhenCancelledDuringMigration_ReturnsCancelledWithoutReindexing(MigrationType type)
    {
        // Arrange
        await AddCompletedStateAsync("1", MigrationType.Versioned);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        _migrationManager.Migrations.Add(new CallbackMigration(type, 2, cancellation.CancelAsync));
        using var configuration = new MigrationJobConfiguration(_client);
        var index = await AddOutdatedIndexAsync(configuration);

        // Act
        var result = await new TestMigrationJob(_migrationManager, configuration).RunAsync(cancellation.Token);

        // Assert
        Assert.True(result.IsCancelled);
        Assert.Equal(1, await index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task Migrations_WhenAppOnlyReadsTheStatus_LaterVersionsAreRecordedWithoutRunning()
    {
        // Arrange
        var repeatable = new RepeatableMigration();
        var firstRelease = await CreateAppManager(repeatable, new Version2Migration()).GetMigrationStatus();
        var third = new CallbackMigration(MigrationType.Versioned, 3, () => Task.CompletedTask);
        var secondRelease = CreateAppManager(repeatable, new Version2Migration(), third);

        // Act
        var statusBeforeRun = await secondRelease.GetMigrationStatus();
        long statesBeforeRun = await _migrationStateRepository.CountAsync(o => o.ImmediateConsistency());
        var result = await secondRelease.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal((2, 3), (firstRelease.CurrentVersion, statusBeforeRun.CurrentVersion));
        Assert.True(firstRelease.NeedsMigration && statusBeforeRun.NeedsMigration);
        Assert.Same(repeatable, Assert.Single(statusBeforeRun.PendingMigrations).Migration);
        Assert.Equal(0, statesBeforeRun);
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal((0, 1), (third.Runs, repeatable.Runs));
        Assert.Null(await _migrationStateRepository.GetByIdAsync("2"));
        Assert.False((await secondRelease.GetMigrationStatus()).NeedsMigration);
    }

    [Fact]
    public async Task Migrations_WhenTwoRunnersStartTogetherOnNewStore_OnlyOneRuns()
    {
        // Arrange
        var otherRunnerStopped = new TaskCompletionSource();
        var repeatable = new CallbackMigration(MigrationType.Repeatable, 1, () => otherRunnerStopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken));
        var version = new CallbackMigration(MigrationType.Versioned, 1, () => Task.CompletedTask);

        // Act
        var runners = Enumerable.Range(0, 2)
            .Select(_ => Task.Run(() => CreateAppManager(version, repeatable).RunMigrationsAsync(TestCancellationToken)))
            .ToArray();
        var stopped = await Task.WhenAny(runners);
        otherRunnerStopped.SetResult();
        var results = await Task.WhenAll(runners);

        // Assert
        Assert.Equal(MigrationResult.UnableToAcquireLock, await stopped);
        Assert.Equal([MigrationResult.Success, MigrationResult.UnableToAcquireLock], results.Order());
        Assert.Equal((0, 1), (version.Runs, repeatable.Runs));
        Assert.Equal(2, await _migrationStateRepository.CountAsync(o => o.ImmediateConsistency()));
        Assert.Equal(MigrationResult.Success, await CreateAppManager(version, repeatable).RunMigrationsAsync(TestCancellationToken));
        Assert.Equal(1, repeatable.Runs);
    }

    [Fact]
    public async Task Migrations_FromNewStoreThroughCancelledAndLongRuns_EachCompleteOnce()
    {
        // Arrange
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        var baseline = new CallbackMigration(MigrationType.Versioned, 1, () => Task.CompletedTask);
        var repeatable = new CallbackMigration(MigrationType.Repeatable, 1, () => shutdown.IsCancellationRequested ? Task.CompletedTask : shutdown.CancelAsync());
        MigrationResult? otherRunner = null;
        var longRunning = new CallbackMigration(MigrationType.VersionedAndResumable, 2, async context =>
        {
            for (int i = 0; i < 4; i++)
            {
                int renewals = context.Lock.RenewalCount;
                await AdvanceTimeAsync(TimeSpan.FromMinutes(10), () => context.Lock.RenewalCount > renewals);
            }

            otherRunner = await CreateAppManager(baseline, repeatable).RunMigrationsAsync(TestCancellationToken);
        });

        // Act
        var cancelledResult = await CreateAppManager(baseline, repeatable).RunMigrationsAsync(shutdown.Token);
        var statusAfterCancel = await CreateAppManager(baseline, repeatable).GetMigrationStatus();
        var result = await CreateAppManager(baseline, repeatable, longRunning).RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Cancelled, cancelledResult);
        Assert.Equal(1, statusAfterCancel.CurrentVersion);
        Assert.Same(repeatable, Assert.Single(statusAfterCancel.PendingMigrations).Migration);
        Assert.Equal(MigrationResult.Success, result);
        Assert.Equal(MigrationResult.UnableToAcquireLock, otherRunner);
        Assert.Equal((0, 2, 1), (baseline.Runs, repeatable.Runs, longRunning.Runs));
        var finalStatus = await CreateAppManager(baseline, repeatable, longRunning).GetMigrationStatus();
        Assert.Equal(2, finalStatus.CurrentVersion);
        Assert.False(finalStatus.NeedsMigration);
        Assert.False(await _lockProvider.IsLockedAsync(MigrationLockName));
    }

    private const string MigrationLockName = "migration-manager";

    private MigrationManager CreateManager(Action<IServiceCollection> configure)
    {
        var services = new ServiceCollection();
        configure(services);
        return new MigrationManager(services.BuildServiceProvider(), _migrationStateRepository, _lockProvider, Log);
    }

    /// <summary>
    /// Creates a manager like a newly started app would, with every migration registered as <see cref="IMigration"/>.
    /// </summary>
    private MigrationManager CreateAppManager(params IMigration[] migrations)
    {
        return CreateManager(services =>
        {
            services.AddSingleton<TimeProvider>(_timeProvider);
            foreach (var migration in migrations)
                services.AddSingleton(migration);
        });
    }

    private Task AddCompletedStateAsync(string id, MigrationType type)
    {
        return _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = id,
            Version = 1,
            MigrationType = type,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });
    }

    private async Task<VersionedIndex> AddOutdatedIndexAsync(MigrationJobConfiguration configuration)
    {
        const string indexName = "migration-job-test";
        await DeleteWildcardIndicesAsync($"{indexName}-v*");
        await new VersionedIndex(_configuration, indexName, 1).ConfigureAsync();

        var index = new VersionedIndex(configuration, indexName, 2);
        configuration.AddIndex(index);
        return index;
    }

    private async Task<ILock> TakeLockFromRunnerAsync()
    {
        await _lockProvider.ReleaseAsync(MigrationLockName);
        return await _lockProvider.AcquireAsync(MigrationLockName, cancellationToken: TestCancellationToken);
    }

    private async Task AdvanceTimeAsync(TimeSpan duration, Func<bool> condition)
    {
        _timeProvider.Advance(duration);
        for (int attempt = 0; attempt < 100 && !condition(); attempt++)
            await Task.Delay(20, TestCancellationToken);

        Assert.True(condition());
    }

    private sealed class LockCacheClient(TimeProvider timeProvider) : InMemoryCacheClient(o => o.TimeProvider(timeProvider)), ICacheClient
    {
        public bool IsUnreachable { get; set; }

        Task<bool> ICacheClient.AddAsync<T>(string key, T value, TimeSpan? expiresIn) => IsUnreachable ? throw new CacheException("Unreachable") : AddAsync(key, value, expiresIn);

        Task<bool> ICacheClient.ReplaceIfEqualAsync<T>(string key, T value, T expected, TimeSpan? expiresIn) => IsUnreachable ? throw new CacheException("Unreachable") : ReplaceIfEqualAsync(key, value, expected, expiresIn);
    }

    private sealed class CallbackMigration(MigrationType type, int? version, Func<MigrationContext, Task> run) : IMigration
    {
        public CallbackMigration(MigrationType type, int? version, Func<Task> run) : this(type, version, _ => run()) { }

        public MigrationType MigrationType => type;
        public int? Version => version;
        public bool RequiresOffline => false;
        public int Runs { get; private set; }

        public Task RunAsync(MigrationContext context)
        {
            Runs++;
            return run(context);
        }
    }

    private sealed class MigrationJobConfiguration(ElasticsearchClient client) : ElasticConfiguration
    {
        protected override ElasticsearchClient CreateElasticClient() => client;
    }

    private sealed class LoggingIndex(IElasticConfiguration configuration, string name) : VersionedIndex(configuration, name, 2)
    {
        public override Task ConfigureAsync() => LogAsync("Configuring");

        public override Task MaintainAsync(bool includeOptionalTasks = true) => Task.CompletedTask;

        public override Task<int> GetCurrentVersionAsync() => Task.FromResult(1);

        public override Task ReindexAsync(Func<int, string?, Task>? progressCallbackAsync = null) => LogAsync("Reindexing");

        private async Task LogAsync(string action)
        {
            // Yield so the indexes run interleaved rather than one after another.
            await Task.Yield();
            _logger.LogInformation("{Action} index {Name}", action, Name);
        }
    }

    private sealed class TestMigrationJob(MigrationManager migrationManager, IElasticConfiguration configuration, ILoggerFactory? loggerFactory = null)
        : ElasticMigrationJobBase(migrationManager, configuration, loggerFactory);
}

public class VersionedWithoutVersionMigration : MigrationBase
{
    public override Task RunAsync(MigrationContext context)
    {
        throw new System.NotImplementedException();
    }
}

public class Version1Migration : MigrationBase
{
    public Version1Migration()
    {
        MigrationType = MigrationType.Versioned;
        Version = 1;
    }

    public override Task RunAsync(MigrationContext context)
    {
        return Task.Delay(100);
    }
}

public class Version2Migration : MigrationBase
{
    public Version2Migration()
    {
        MigrationType = MigrationType.Versioned;
        Version = 2;
    }

    public override Task RunAsync(MigrationContext context)
    {
        return Task.Delay(100);
    }
}

public class Version3Migration : MigrationBase
{
    public Version3Migration()
    {
        MigrationType = MigrationType.Versioned;
        Version = 3;
    }

    public override Task RunAsync(MigrationContext context)
    {
        return Task.Delay(100);
    }
}

public class FailingMigration : MigrationBase
{
    public FailingMigration(int version = 3)
    {
        MigrationType = MigrationType.Versioned;
        Version = version;
    }

    public int Attempts { get; set; }

    public override Task RunAsync(MigrationContext context)
    {
        Attempts++;
        return Task.FromException(new ApplicationException("Boom"));
    }
}

public class FailingResumableMigration : MigrationBase
{
    public FailingResumableMigration(int version = 3)
    {
        MigrationType = MigrationType.VersionedAndResumable;
        Version = version;
    }

    public int Attempts { get; set; }

    public override Task RunAsync(MigrationContext context)
    {
        Attempts++;
        if (Attempts <= 3)
            return Task.FromException(new ApplicationException("Boom"));

        return Task.CompletedTask;
    }
}

public class RepeatableMigration : MigrationBase
{
    public RepeatableMigration()
    {
        MigrationType = MigrationType.Repeatable;
    }

    public void SetVersion(int? version)
    {
        Version = version;
    }

    public int Runs { get; set; }

    public override Task RunAsync(MigrationContext context)
    {
        Runs++;
        return Task.CompletedTask;
    }
}
