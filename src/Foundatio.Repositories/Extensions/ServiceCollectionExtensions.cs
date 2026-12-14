using System;
using System.Linq;
using System.Reflection;
using Foundatio.Repositories.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Foundatio.Repositories.Extensions;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers every public, non-abstract <see cref="IMigration"/> in the given assemblies as a singleton and
    /// registers <see cref="MigrationManager"/>. See <see cref="AddMigrationsFromAssembly"/> for details.
    /// </summary>
    public static IServiceCollection AddMigrationsFromAssemblies(this IServiceCollection services, params Assembly[] assemblies)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(assemblies);

        foreach (var assembly in assemblies)
            services.AddMigrationsFromAssembly(assembly);

        return services;
    }

    /// <summary>
    /// Registers every public, non-abstract <see cref="IMigration"/> in the given assembly as a singleton, both as
    /// <see cref="IMigration"/> and as its own type, and registers <see cref="MigrationManager"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="MigrationManager"/> uses the registered <see cref="IMigration"/> services unless migrations were
    /// added to it explicitly before first use. Calling this more than once, with the same or with different
    /// assemblies, is safe: each migration is registered once and different assemblies are combined.
    /// </para>
    /// <para>
    /// Only the given assembly is scanned. Types that cannot be loaded are skipped and reported as a warning by
    /// <see cref="MigrationManager"/>. Migration classes must be public. This method uses reflection and is not
    /// trim or Native AOT safe. If no migrations are found, nothing is registered and
    /// <see cref="MigrationManager"/> logs a warning when it is first used.
    /// </para>
    /// <para>
    /// Duplicate migration versions across assemblies cannot be detected here because the version is an instance
    /// property; they are reported by <see cref="MigrationManager"/> on first use.
    /// </para>
    /// </remarks>
    public static IServiceCollection AddMigrationsFromAssembly(this IServiceCollection services, Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(assembly);

        var scanResult = MigrationTypeScanner.Scan(assembly);
        foreach (var migrationType in scanResult.Types)
        {
            services.TryAddEnumerable(ServiceDescriptor.Singleton(typeof(IMigration), migrationType));
            services.TryAddSingleton(migrationType);
        }

        if (scanResult.LoaderMessages is not null)
        {
            string assemblyName = assembly.FullName ?? assembly.GetName().Name ?? "unknown";
            bool alreadyRecorded = services.Any(d => d.ServiceType == typeof(MigrationAssemblyLoadFailure)
                && d.ImplementationInstance is MigrationAssemblyLoadFailure failure
                && String.Equals(failure.AssemblyName, assemblyName, StringComparison.Ordinal));

            if (!alreadyRecorded)
                services.AddSingleton(new MigrationAssemblyLoadFailure(assemblyName, scanResult.LoaderMessages));
        }

        services.TryAddSingleton<MigrationManager>();

        return services;
    }

    /// <summary>
    /// Registers every public, non-abstract <see cref="IMigration"/> in the assembly that contains
    /// <typeparamref name="T"/>. <typeparamref name="T"/> can be any type in that assembly.
    /// See <see cref="AddMigrationsFromAssembly"/> for details.
    /// </summary>
    public static IServiceCollection AddMigrationsFromAssemblyContaining<T>(this IServiceCollection services)
    {
        return services.AddMigrationsFromAssembly(typeof(T).Assembly);
    }
}
