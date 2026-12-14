using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;

namespace Foundatio.Repositories.Migrations;

internal readonly record struct MigrationScanResult(IReadOnlyList<Type> Types, string? LoaderMessages);

internal static class MigrationTypeScanner
{
    /// <summary>
    /// Finds the migration types in an assembly. If some types in the assembly cannot be loaded, the types that
    /// did load are still returned and the loader messages describe what failed.
    /// </summary>
    public static MigrationScanResult Scan(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        try
        {
            return new MigrationScanResult(FilterMigrationTypes(assembly.GetTypes()), null);
        }
        catch (ReflectionTypeLoadException ex)
        {
            string loaderMessages = String.Join(", ", (ex.LoaderExceptions ?? []).OfType<Exception>().Select(le => le.Message));
            return new MigrationScanResult(FilterMigrationTypes(ex.Types), loaderMessages);
        }
    }

    /// <summary>
    /// Keeps public, non-abstract, non-generic-definition classes that implement <see cref="IMigration"/>,
    /// ignoring the <c>null</c> entries <see cref="ReflectionTypeLoadException.Types"/> uses for types that failed to load.
    /// Order is preserved.
    /// </summary>
    public static IReadOnlyList<Type> FilterMigrationTypes(IEnumerable<Type?> types)
    {
        ArgumentNullException.ThrowIfNull(types);

        var migrationTypes = new List<Type>();
        foreach (var type in types)
        {
            if (type is not null && IsMigrationType(type))
                migrationTypes.Add(type);
        }

        return migrationTypes;
    }

    private static bool IsMigrationType(Type type)
    {
        return type.IsClass
            && !type.IsNotPublic
            && !type.IsAbstract
            && !type.IsGenericTypeDefinition
            && typeof(IMigration).IsAssignableFrom(type);
    }
}
