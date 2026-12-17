using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Elasticsearch.Tests.Utility;
using Foundatio.Repositories.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class MigrationTests : ElasticRepositoryTestBase
{
    private MigrationIndex _migrationIndex = null!;
    private MigrationManager _migrationManager = null!;
    private MigrationStateRepository _migrationStateRepository = null!;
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

        var cacheClient = new InMemoryCacheClient();
        var messageBus = new InMemoryMessageBus();
        _lockProvider = new CacheLockProvider(cacheClient, messageBus, Log);
        _migrationStateRepository = new MigrationStateRepository(_migrationIndex);

        var serviceCollection = new ServiceCollection();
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
        Assert.False(migrationStatus.NeedsMigration);
        Assert.Equal(3, migrationStatus.CurrentVersion);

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
    public async Task RunMigrationsAsync_WithVersionedMigration_LogsWithinMigrationScope()
    {
        // Arrange
        var loggerFactory = new ScopeCapturingLoggerFactory(Log);
        var migrationManager = new MigrationManager(_serviceProvider, _migrationStateRepository, _lockProvider, loggerFactory);
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });
        migrationManager.AddMigration<Version3Migration>();

        // Act
        var result = await migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        var started = Assert.Single(loggerFactory.Entries, e => e.Message.StartsWith("Starting migration"));
        var completed = Assert.Single(loggerFactory.Entries, e => e.Message.StartsWith("Completed migration"));
        foreach (var entry in new[] { started, completed })
        {
            Assert.Equal("3", entry.Scope["MigrationId"]);
            Assert.Equal(MigrationType.Versioned, entry.Scope["MigrationType"]);
            Assert.Equal(3, entry.Scope["MigrationVersion"]);
        }
    }

    [Fact]
    public async Task RunMigrationsAsync_WithRepeatableMigrationWithoutVersion_LogsWithoutMigrationVersion()
    {
        // Arrange
        var loggerFactory = new ScopeCapturingLoggerFactory(Log);
        var migrationManager = new MigrationManager(_serviceProvider, _migrationStateRepository, _lockProvider, loggerFactory);
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });
        migrationManager.AddMigration<RepeatableMigration>();

        // Act
        var result = await migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Success, result);
        var started = Assert.Single(loggerFactory.Entries, e => e.Message.StartsWith("Starting migration"));
        Assert.Equal(typeof(RepeatableMigration).FullName, started.Scope["MigrationId"]);
        Assert.Equal(MigrationType.Repeatable, started.Scope["MigrationType"]);
        Assert.False(started.Scope.ContainsKey("MigrationVersion"));
    }

    [Fact]
    public async Task RunMigrationsAsync_WithFailingMigration_LogsFailureWithinMigrationScope()
    {
        // Arrange
        var loggerFactory = new ScopeCapturingLoggerFactory(Log);
        var migrationManager = new MigrationManager(_serviceProvider, _migrationStateRepository, _lockProvider, loggerFactory);
        await _migrationStateRepository.AddAsync(new MigrationState
        {
            Id = "1",
            Version = 1,
            MigrationType = MigrationType.Versioned,
            StartedUtc = DateTime.UtcNow,
            CompletedUtc = DateTime.UtcNow
        });
        migrationManager.AddMigration<FailingMigration>();

        // Act
        var result = await migrationManager.RunMigrationsAsync(TestCancellationToken);

        // Assert
        Assert.Equal(MigrationResult.Failed, result);
        var failed = Assert.Single(loggerFactory.Entries, e => e.Message.StartsWith("Failed running migration"));
        Assert.Equal("3", failed.Scope["MigrationId"]);
        Assert.Equal(MigrationType.Versioned, failed.Scope["MigrationType"]);
        Assert.Equal(3, failed.Scope["MigrationVersion"]);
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
    public FailingMigration()
    {
        MigrationType = MigrationType.Versioned;
        Version = 3;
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
    public FailingResumableMigration()
    {
        MigrationType = MigrationType.VersionedAndResumable;
        Version = 3;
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
