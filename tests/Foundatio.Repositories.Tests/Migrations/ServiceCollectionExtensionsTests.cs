using System;
using System.Linq;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Foundatio.Repositories.Tests.Migrations;

public class ServiceCollectionExtensionsTests
{
    private static readonly Type[] _expectedMigrationTypes = [typeof(FirstTestMigration), typeof(RepeatableTestMigration), typeof(SecondTestMigration)];

    [Fact]
    public void AddMigrationsFromAssembly_WithMigrationsInAssembly_RegistersIMigrationConcreteTypesAndManager()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);

        // Assert
        Assert.Equal(_expectedMigrationTypes, GetRegisteredMigrationTypes(services).OrderBy(t => t.Name));
        foreach (var migrationType in _expectedMigrationTypes)
            Assert.Single(services, d => d.ServiceType == migrationType && d.Lifetime == ServiceLifetime.Singleton);

        Assert.Single(services, d => d.ServiceType == typeof(MigrationManager) && d.Lifetime == ServiceLifetime.Singleton);
    }

    [Fact]
    public void AddMigrationsFromAssembly_CalledTwice_RegistersEachMigrationOnce()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);
        int registrationCount = services.Count;
        services.AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);

        // Assert
        Assert.Equal(registrationCount, services.Count);
        Assert.Equal(_expectedMigrationTypes.Length, GetRegisteredMigrationTypes(services).Count());
    }

    [Fact]
    public void AddMigrationsFromAssemblyContaining_RegistersSameMigrationsAsAssembly()
    {
        // Arrange
        var byAssembly = new ServiceCollection().AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);
        var byType = new ServiceCollection();

        // Act
        byType.AddMigrationsFromAssemblyContaining<SecondTestMigration>();

        // Assert
        Assert.Equal(GetRegisteredMigrationTypes(byAssembly), GetRegisteredMigrationTypes(byType));
    }

    [Fact]
    public void AddMigrationsFromAssemblies_WithMultipleAssemblies_RegistersUnionOnce()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMigrationsFromAssemblies(typeof(object).Assembly, typeof(FirstTestMigration).Assembly, typeof(FirstTestMigration).Assembly);

        // Assert
        Assert.Equal(_expectedMigrationTypes, GetRegisteredMigrationTypes(services).OrderBy(t => t.Name));
        Assert.Single(services, d => d.ServiceType == typeof(MigrationManager));
    }

    [Fact]
    public void AddMigrationsFromAssembly_WithAssemblyWithoutMigrations_RegistersOnlyManager()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMigrationsFromAssembly(typeof(object).Assembly);

        // Assert
        Assert.Empty(GetRegisteredMigrationTypes(services));
        Assert.Single(services);
        Assert.Equal(typeof(MigrationManager), services[0].ServiceType);
    }

    [Fact]
    public void AddMigrationsFromAssembly_WithExistingManagerRegistration_KeepsExistingRegistration()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<MigrationManager>(_ => throw new InvalidOperationException("Existing registration was used"));

        // Act
        services.AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);

        // Assert
        Assert.Single(services, d => d.ServiceType == typeof(MigrationManager));
        Assert.NotNull(services.Single(d => d.ServiceType == typeof(MigrationManager)).ImplementationFactory);
    }

    [Fact]
    public void AddMigrationsFromAssembly_WithExistingIMigrationRegistration_DoesNotDuplicateIt()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton(typeof(IMigration), typeof(FirstTestMigration));

        // Act
        services.AddMigrationsFromAssembly(typeof(FirstTestMigration).Assembly);

        // Assert
        Assert.Single(services, d => d.ServiceType == typeof(IMigration) && d.ImplementationType == typeof(FirstTestMigration));
    }

    [Fact]
    public void AddMigrationsFromAssembly_WithNullArguments_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => ServiceCollectionExtensions.AddMigrationsFromAssembly(null!, typeof(FirstTestMigration).Assembly));
        Assert.Throws<ArgumentNullException>(() => new ServiceCollection().AddMigrationsFromAssembly(null!));
        Assert.Throws<ArgumentNullException>(() => new ServiceCollection().AddMigrationsFromAssemblies(null!));
    }

    private static Type[] GetRegisteredMigrationTypes(IServiceCollection services)
    {
        return services
            .Where(d => d.ServiceType == typeof(IMigration))
            .Select(d => d.ImplementationType!)
            .ToArray();
    }
}
