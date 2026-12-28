using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.Loader;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Caching;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Repositories.Migrations;
using Foundatio.Xunit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Tests.Migrations;

public sealed class MigrationDiscoveryTests : TestWithLoggingBase
{
    public MigrationDiscoveryTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData(typeof(FirstMigration), true)]
    [InlineData(typeof(FirstMigration), false)]
    [InlineData(typeof(InternalMigration), true)]
    public async Task GetMigrationStatus_WhenAMigrationIsNotRegisteredAsIMigration_Throws(Type migrationType, bool isRegisteredByItsOwnType)
    {
        // Arrange
        var services = new ServiceCollection().AddSingleton<IMigration, SecondMigration>();
        if (isRegisteredByItsOwnType)
            services.AddSingleton(migrationType);
        var manager = CreateManager(services);

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => manager.GetMigrationStatus());

        // Assert
        Assert.Contains(migrationType.Name, exception.Message);
        Assert.Contains("services.AddMigrationsFromAssembly", exception.Message);
        Assert.DoesNotContain(nameof(SecondMigration), exception.Message);
        Assert.DoesNotContain(nameof(NestedInternalMigration), exception.Message);
        await Assert.ThrowsAsync<InvalidOperationException>(() => manager.GetMigrationStatus());
    }

    [Fact]
    public async Task GetMigrationStatus_WhenAnotherAssemblyOnlyRegistersConcreteTypes_Throws()
    {
        // Arrange: the assembly only references Foundatio.Repositories through the base class in this one
        var otherAssembly = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("OtherAssembly"), AssemblyBuilderAccess.RunAndCollect);
        var migrationType = otherAssembly.DefineDynamicModule("Main").DefineType("OtherAssemblyMigration", TypeAttributes.Public, typeof(FirstMigration)).CreateType();
        var manager = CreateManager(new ServiceCollection()
            .AddSingleton(migrationType)
            .AddSingleton<IMigration, SecondMigration>());

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => manager.GetMigrationStatus());

        // Assert
        Assert.Contains(migrationType.Name, exception.Message);
    }

    [Fact]
    public async Task GetMigrationStatus_WhenTheAssemblyOfABaseClassIsNotLoadedYet_Throws()
    {
        // Arrange: the assembly only references Foundatio.Repositories through a base class in an assembly that isn't loaded
        var baseAssembly = new PersistedAssemblyBuilder(new AssemblyName("NotLoadedYet"), typeof(object).Assembly);
        var baseType = baseAssembly.DefineDynamicModule("Main").DefineType("CompanyMigration", TypeAttributes.Public, typeof(FirstMigration));
        baseType.CreateType();
        var assembly = new PersistedAssemblyBuilder(new AssemblyName("Loaded"), typeof(object).Assembly);
        assembly.DefineDynamicModule("Main").DefineType("ForgottenMigration", TypeAttributes.Public, baseType).CreateType();

        var context = new AssemblyLoadContext(null, isCollectible: true);
        context.Resolving += (_, name) => String.Equals(name.Name, "NotLoadedYet") ? Load(baseAssembly) : null;
        Load(assembly);
        var manager = CreateManager(new ServiceCollection().AddSingleton<IMigration, SecondMigration>());

        // Act
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => manager.GetMigrationStatus());
        context.Unload();

        // Assert
        Assert.Contains("ForgottenMigration", exception.Message);

        Assembly Load(PersistedAssemblyBuilder builder)
        {
            using var stream = new MemoryStream();
            builder.Save(stream);
            stream.Position = 0;
            return context.LoadFromStream(stream);
        }
    }

    [Fact]
    public async Task GetMigrationStatus_WhenRegisteredMigrationsShareAVersion_Throws()
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection()
            .AddSingleton<IMigration, FirstMigration>()
            .AddSingleton<IMigration, OtherFirstMigration>());

        // Act
        var exception = await Assert.ThrowsAsync<ArgumentException>(() => manager.GetMigrationStatus());

        // Assert
        Assert.Contains(nameof(OtherFirstMigration), exception.Message);
    }

    [Theory]
    [InlineData(MigrationType.Versioned)]
    [InlineData(MigrationType.Repeatable)]
    public async Task GetMigrationStatus_WhenInstancesOfOneTypeShareAnId_Throws(MigrationType type)
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection()
            .AddSingleton<IMigration>(new InternalMigration(type))
            .AddSingleton<IMigration>(new InternalMigration(type)));

        // Act
        var exception = await Assert.ThrowsAsync<ArgumentException>(() => manager.GetMigrationStatus());

        // Assert
        Assert.Contains(nameof(InternalMigration), exception.Message);
    }

    [Fact]
    public void AddMigration_WithRepeatableRevisionEqualToAnAddedVersion_AddsBoth()
    {
        // Arrange
        var repeatable = new InternalMigration(MigrationType.Repeatable, 1);
        var manager = CreateManager(new ServiceCollection().AddSingleton<FirstMigration>().AddSingleton(repeatable));

        // Act
        manager.AddMigration<FirstMigration>();
        manager.AddMigration<InternalMigration>();

        // Assert
        Assert.Equal(2, manager.Migrations.Count);
    }

    [Fact]
    public async Task RunMigrationsAsync_WithoutRegisteredMigrations_WarnsAboutTheScan()
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection());

        // Act
        await Assert.ThrowsAsync<ArgumentException>(() => manager.RunMigrationsAsync(TestCancellationToken));

        // Assert
        Assert.Single(Log.LogEntries, e => e.LogLevel is LogLevel.Warning && e.Message.Contains("services.AddMigrationsFromAssembly"));
    }

    [Fact]
    public async Task RunMigrationsAsync_AfterFailedScan_DoesNotKeepAPartialList()
    {
        // Arrange
        var manager = CreateManager(new ServiceCollection().AddSingleton<FirstMigration>());
        await Assert.ThrowsAsync<ArgumentException>(() => manager.RunMigrationsAsync(TestCancellationToken));

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() => manager.RunMigrationsAsync(TestCancellationToken));
        Assert.Empty(manager.Migrations);
    }

    [Theory]
    [InlineData(typeof(SecondMigration), typeof(ReflectionTypeLoadException), true)]
    [InlineData(typeof(MigrationState), typeof(ArgumentException), true)]
    [InlineData(typeof(object), typeof(ArgumentException), false)]
    public async Task RunMigrationsAsync_WhenALoadedAssemblyIsPartiallyLoadable_ThrowsOnlyIfItHasMigrations(Type baseType, Type expectedException, bool warns)
    {
        // Arrange: an unfinished type makes GetTypes throw, and the migrations in this assembly aren't registered
        var module = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("PartiallyLoadable"), AssemblyBuilderAccess.RunAndCollect).DefineDynamicModule("Main");
        module.DefineType("Loadable", TypeAttributes.Public, baseType).CreateType();
        var unfinishedType = module.DefineType("Unfinished", TypeAttributes.Public);
        var manager = CreateManager(new ServiceCollection());

        // Act
        var exception = await Record.ExceptionAsync(async () => await manager.RunMigrationsAsync(TestCancellationToken));
        unfinishedType.CreateType();

        // Assert
        Assert.IsType(expectedException, exception);
        Assert.Empty(manager.Migrations);
        Assert.Equal(warns, Log.LogEntries.Any(e => e.LogLevel is LogLevel.Warning && e.Message.Contains("PartiallyLoadable")));
    }

    [Fact]
    public async Task AddMigrationsFromAssembly_WhenCalledConcurrently_KeepsTheAddedMigrations()
    {
        // Arrange: without a lock, both calls reach the first migration before either adds it
        using var bothStarted = new Barrier(2);
        var manager = CreateManager(new ServiceCollection()
            .AddSingleton<SecondMigration>()
            .AddTransient(_ =>
            {
                bothStarted.SignalAndWait(TimeSpan.FromMilliseconds(200));
                return new FirstMigration();
            }));
        var assembly = new StubAssembly(typeof(FirstMigration), typeof(SecondMigration));

        // Act
        var exceptions = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(() => Record.Exception(() => manager.AddMigrationsFromAssembly(assembly)))));

        // Assert
        Assert.IsType<ArgumentException>(Assert.Single(exceptions, e => e is not null));
        Assert.Equal([typeof(FirstMigration), typeof(SecondMigration)], manager.Migrations.Select(m => m.GetType()));
    }

    [Fact]
    public void AddMigrationsFromAssembly_WhenSomeTypesCannotBeLoaded_Throws()
    {
        // Arrange
        var assembly = new StubAssembly(typeof(SecondMigration), null);
        var services = new ServiceCollection().AddSingleton<SecondMigration>();
        var manager = CreateManager(services);

        // Act & Assert
        Assert.Throws<ReflectionTypeLoadException>(() => manager.AddMigrationsFromAssembly(assembly));
        Assert.Throws<ReflectionTypeLoadException>(() => services.AddMigrationsFromAssembly(assembly));
        Assert.Empty(manager.Migrations);
    }

    [Fact]
    public void AddMigrations_WithNull_Throws()
    {
        // Arrange
        var services = new ServiceCollection();
        var manager = CreateManager(services);

        // Act & Assert
        Assert.Throws<ArgumentNullException>("assembly", () => manager.AddMigrationsFromAssembly(null!));
        Assert.Throws<ArgumentNullException>("assembly", () => services.AddMigrationsFromAssembly(null!));
        Assert.Throws<ArgumentNullException>("migrationTypes", () => manager.AddMigration((IEnumerable<Type>)null!));
    }

    [Theory]
    [InlineData(typeof(GenericMigration<>))]
    [InlineData(typeof(InternalMigration))]
    public void AddMigrationsFromAssembly_WithTypeThatIsNotAPublicMigration_IgnoresIt(Type ignoredType)
    {
        // Arrange
        var assembly = new StubAssembly(typeof(FirstMigration), ignoredType);
        var services = new ServiceCollection();
        var manager = CreateManager(new ServiceCollection().AddSingleton<FirstMigration>());

        // Act
        services.AddMigrationsFromAssembly(assembly);
        manager.AddMigrationsFromAssembly(assembly);

        // Assert
        Assert.Equal(typeof(FirstMigration), Assert.Single(services).ImplementationType);
        Assert.IsType<FirstMigration>(Assert.Single(manager.Migrations));
    }

    [Fact]
    public void AddMigrationsFromAssembly_WithNestedInternalMigration_OnlyTheManagerAddsIt()
    {
        // Arrange
        var assembly = new StubAssembly(typeof(NestedInternalMigration));
        var services = new ServiceCollection();
        var manager = CreateManager(new ServiceCollection().AddSingleton<NestedInternalMigration>());

        // Act
        services.AddMigrationsFromAssembly(assembly);
        manager.AddMigrationsFromAssembly(assembly);

        // Assert
        Assert.Empty(services);
        Assert.IsType<NestedInternalMigration>(Assert.Single(manager.Migrations));
        Assert.Throws<ArgumentException>(() => CreateManager(services).AddMigrationsFromAssembly(assembly));
    }

    [Fact]
    public void AddMigrationsFromAssembly_CalledTwice_RegistersEachPublicMigrationOnce()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddScoped<IMigration, FirstMigration>();

        // Act
        services.AddMigrationsFromAssembly(typeof(FirstMigration).Assembly);
        services.AddMigrationsFromAssembly(typeof(FirstMigration).Assembly);

        // Assert
        Assert.All(services, d => Assert.Equal(typeof(IMigration), d.ServiceType));
        Assert.Equal([ServiceLifetime.Scoped, ServiceLifetime.Singleton, ServiceLifetime.Singleton], services.Select(d => d.Lifetime));
        Assert.Equal([nameof(FirstMigration), nameof(OtherFirstMigration), nameof(SecondMigration)], services.Select(d => d.ImplementationType!.Name).Order());
    }

    private MigrationManager CreateManager(IServiceCollection services)
    {
        var lockProvider = new CacheLockProvider(new InMemoryCacheClient(), new InMemoryMessageBus(), Log);
        return new MigrationManager(services.BuildServiceProvider(), null!, lockProvider, Log);
    }

    private sealed class StubAssembly(params Type?[] types) : Assembly
    {
        public override string FullName => nameof(StubAssembly);

        public override Type[] GetTypes() => types.Contains(null)
            ? throw new ReflectionTypeLoadException(types, [new TypeLoadException("Missing dependency")])
            : types.OfType<Type>().ToArray();
    }

    internal sealed class NestedInternalMigration : MigrationBase;
}

public class FirstMigration : MigrationBase
{
    public override int? Version => 1;
}

public class OtherFirstMigration : MigrationBase
{
    public override int? Version => 1;
}

public class SecondMigration : MigrationBase
{
    public override int? Version => 2;
}

internal class InternalMigration : MigrationBase
{
    public InternalMigration(MigrationType type = MigrationType.Versioned, int version = 4)
    {
        MigrationType = type;
        Version = version;
    }
}

public class GenericMigration<T> : MigrationBase
{
    public override int? Version => 3;
}
