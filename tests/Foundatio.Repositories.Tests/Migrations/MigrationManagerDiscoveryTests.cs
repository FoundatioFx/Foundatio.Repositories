using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Migrations;
using Foundatio.Xunit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Tests.Migrations;

public class MigrationManagerDiscoveryTests : TestWithLoggingBase
{
    private static readonly Assembly _testAssembly = typeof(FirstTestMigration).Assembly;

    public MigrationManagerDiscoveryTests(ITestOutputHelper output) : base(output)
    {
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithIMigrationRegisteredInDi_UsesRegistrationsWithoutScanning()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        var manager = CreateManager(services);

        // Act
        manager.EnsureMigrationsDiscovered();
        var migrationTypes = manager.Migrations.Select(m => m.GetType()).ToArray();

        // Assert
        Assert.Equal(GetRegisteredMigrationTypes(services), migrationTypes);
        Assert.Equal(3, migrationTypes.Length);
        Assert.Equal(0, manager.LoadedAssembliesRequests);
        Assert.Empty(GetWarnings());
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithDuplicateIMigrationRegistrations_DeduplicatesByConcreteType()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<IMigration, FirstTestMigration>();
        services.AddSingleton<IMigration, FirstTestMigration>();
        services.AddSingleton<FirstTestMigration>();
        var manager = CreateManager(services);

        // Act
        manager.EnsureMigrationsDiscovered();
        var migrations = manager.Migrations;

        // Assert
        Assert.Single(migrations);
        Assert.IsType<FirstTestMigration>(migrations.Single());
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithExplicitAddBeforeFirstAccess_IgnoresDiRegisteredExtras()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        var manager = CreateManager(services);

        // Act
        manager.AddMigration<SecondTestMigration>();
        manager.EnsureMigrationsDiscovered();

        // Assert
        Assert.IsType<SecondTestMigration>(Assert.Single(manager.Migrations));
        Assert.Equal(0, manager.LoadedAssembliesRequests);
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithOnlyConcreteTypesRegistered_FallsBackToScanAndWarns()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<FirstTestMigration>();
        services.AddSingleton<SecondTestMigration>();
        services.AddSingleton<RepeatableTestMigration>();
        var manager = CreateManager(services, _testAssembly);

        // Act
        manager.EnsureMigrationsDiscovered();
        var migrationTypes = manager.Migrations.Select(m => m.GetType()).OrderBy(t => t.Name).ToArray();

        // Assert
        Assert.Equal([typeof(FirstTestMigration), typeof(RepeatableTestMigration), typeof(SecondTestMigration)], migrationTypes);
        Assert.Equal(1, manager.LoadedAssembliesRequests);
        Assert.Single(GetWarnings(), e => e.Message.Contains("scanning all loaded assemblies"));
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithNothingFound_WarnsOnceAndIsEmpty()
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection(), typeof(object).Assembly);

        // Act
        manager.EnsureMigrationsDiscovered();
        var firstCount = manager.Migrations.Count;
        manager.EnsureMigrationsDiscovered();
        var secondCount = manager.Migrations.Count;

        // Assert
        Assert.Equal(0, firstCount);
        Assert.Equal(0, secondCount);
        Assert.Equal(1, manager.LoadedAssembliesRequests);
        Assert.Single(GetWarnings(), e => e.Message.Contains("No migrations were found"));
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithRecordedAssemblyLoadFailure_LogsWarning()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        services.AddSingleton(new MigrationAssemblyLoadFailure("Some.Assembly", "Could not load file or assembly 'Missing'"));
        var manager = CreateManager(services);

        // Act
        manager.EnsureMigrationsDiscovered();
        var count = manager.Migrations.Count;

        // Assert
        Assert.Equal(3, count);
        Assert.Single(GetWarnings(), e => e.Message.Contains("Some.Assembly") && e.Message.Contains("Missing"));
    }

    [Fact]
    public void EnsureMigrationsDiscovered_WithDuplicateVersionsRegistered_ThrowsOnEveryAccessAndLeavesListEmpty()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<IMigration, FirstTestMigration>();
        services.AddSingleton<IMigration, DuplicateVersionTestMigration>();
        var manager = CreateManager(services);

        // Act and Assert
        Assert.Throws<ArgumentException>(() => manager.EnsureMigrationsDiscovered());
        Assert.Throws<ArgumentException>(() => manager.EnsureMigrationsDiscovered());
        Assert.Empty(manager.RawMigrations);
    }

    [Fact]
    public async Task EnsureMigrationsDiscovered_WhenAccessedConcurrently_DiscoversOnce()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        var manager = CreateManager(services);

        // Act
        var counts = await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => Task.Run(() =>
        {
            manager.EnsureMigrationsDiscovered();
            return manager.Migrations.Count;
        })));

        // Assert
        Assert.All(counts, count => Assert.Equal(3, count));
        Assert.Equal(3, manager.RawMigrations.Count);
        Assert.Equal(0, manager.LoadedAssembliesRequests);
    }

    [Fact]
    public void AddMigration_SameTypeTwice_IsIgnored()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<FirstTestMigration>();
        services.AddSingleton<RepeatableTestMigration>();
        var manager = CreateManager(services);

        // Act
        manager.AddMigration<FirstTestMigration>();
        manager.AddMigration<FirstTestMigration>();
        manager.AddMigration<RepeatableTestMigration>();
        manager.AddMigration<RepeatableTestMigration>();

        // Assert
        Assert.Equal([typeof(FirstTestMigration), typeof(RepeatableTestMigration)], manager.Migrations.Select(m => m.GetType()));
    }

    [Fact]
    public void AddMigration_DifferentTypesWithSameVersion_Throws()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<FirstTestMigration>();
        services.AddSingleton<DuplicateVersionTestMigration>();
        var manager = CreateManager(services);
        manager.AddMigration<FirstTestMigration>();

        // Act and Assert
        Assert.Throws<ArgumentException>(() => manager.AddMigration<DuplicateVersionTestMigration>());
    }

    [Fact]
    public void AddMigration_WithTypeNotRegisteredInDi_Throws()
    {
        var manager = CreateManager(new ServiceCollection());

        Assert.Throws<ArgumentException>(() => manager.AddMigration<FirstTestMigration>());
    }

    [Fact]
    public void AddMigration_WithInstance_AddsOnceAndRejectsNull()
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection());

        // Act
        manager.AddMigration(new FirstTestMigration());
        manager.AddMigration(new FirstTestMigration());

        // Assert
        Assert.Single(manager.Migrations);
        Assert.Throws<ArgumentNullException>(() => manager.AddMigration((IMigration)null!));
    }

    [Fact]
    public void Migrations_AfterDiscovery_IsReadOnly()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        var manager = CreateManager(services);

        // Act
        var migrations = manager.Migrations;

        // Assert
        Assert.True(migrations.IsReadOnly);
        Assert.Throws<NotSupportedException>(() => migrations.Add(new FirstTestMigration()));
        Assert.Throws<NotSupportedException>(() => migrations.Clear());
    }

    [Fact]
    public void AddMigration_AfterFirstAccess_ThrowsInvalidOperationException()
    {
        // Arrange
        var services = new ServiceCollection().AddMigrationsFromAssembly(_testAssembly);
        var manager = CreateManager(services);
        Assert.Equal(3, manager.Migrations.Count);

        // Act and Assert
        Assert.Throws<InvalidOperationException>(() => manager.AddMigration<FirstTestMigration>());
        Assert.Throws<InvalidOperationException>(() => manager.AddMigration(typeof(FirstTestMigration)));
        Assert.Throws<InvalidOperationException>(() => manager.AddMigration(new FirstTestMigration()));
        Assert.Throws<InvalidOperationException>(() => manager.AddMigration([typeof(FirstTestMigration)]));
        Assert.Throws<InvalidOperationException>(() => manager.AddMigrationsFromAssembly(_testAssembly));
        Assert.Throws<InvalidOperationException>(() => manager.AddMigrationsFromAssembly<FirstTestMigration>());
        Assert.Throws<InvalidOperationException>(() => manager.AddMigrationsFromLoadedAssemblies());
        Assert.Equal(3, manager.RawMigrations.Count);
    }

    [Fact]
    public void AddMigration_AfterFirstAccessWithExplicitMigrations_ThrowsInvalidOperationException()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<FirstTestMigration>();
        services.AddSingleton<SecondTestMigration>();
        var manager = CreateManager(services);
        manager.AddMigration<FirstTestMigration>();
        Assert.Single(manager.Migrations);

        // Act and Assert
        var exception = Assert.Throws<InvalidOperationException>(() => manager.AddMigration<SecondTestMigration>());
        Assert.Contains("frozen", exception.Message);
    }

    [Fact]
    public void AddMigration_WhenDiscoveryFailed_DoesNotFreezeTheList()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<IMigration, FirstTestMigration>();
        services.AddSingleton<IMigration, DuplicateVersionTestMigration>();
        var manager = CreateManager(services);
        Assert.Throws<ArgumentException>(() => manager.Migrations);

        // Act
        manager.AddMigration(new FirstTestMigration());

        // Assert
        Assert.Single(manager.RawMigrations);
    }

    private TestMigrationManager CreateManager(IServiceCollection services, params Assembly[] loadedAssemblies)
    {
        return new TestMigrationManager(services.BuildServiceProvider(), Log, loadedAssemblies);
    }

    private IEnumerable<LogEntry> GetWarnings()
    {
        return Log.LogEntries.Where(e => e.LogLevel == LogLevel.Warning);
    }

    private static Type[] GetRegisteredMigrationTypes(IServiceCollection services)
    {
        return services
            .Where(d => d.ServiceType == typeof(IMigration))
            .Select(d => d.ImplementationType!)
            .ToArray();
    }

    private sealed class TestMigrationManager : MigrationManager
    {
        private readonly Assembly[] _loadedAssemblies;
        private int _loadedAssembliesRequests;

        public TestMigrationManager(IServiceProvider serviceProvider, ILoggerFactory loggerFactory, Assembly[] loadedAssemblies)
            : base(serviceProvider, null!, null!, loggerFactory)
        {
            _loadedAssemblies = loadedAssemblies;
        }

        public int LoadedAssembliesRequests => _loadedAssembliesRequests;

        public List<IMigration> RawMigrations => _migrations;

        internal override IEnumerable<Assembly> GetLoadedAssemblies()
        {
            System.Threading.Interlocked.Increment(ref _loadedAssembliesRequests);
            return _loadedAssemblies;
        }
    }
}
