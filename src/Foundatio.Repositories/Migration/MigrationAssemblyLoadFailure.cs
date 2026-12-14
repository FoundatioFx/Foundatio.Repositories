namespace Foundatio.Repositories.Migrations;

/// <summary>
/// Records that an assembly passed to <c>AddMigrationsFromAssembly</c> could not be fully loaded, so
/// <see cref="MigrationManager"/> can warn about it when it has a logger available.
/// </summary>
internal sealed record MigrationAssemblyLoadFailure(string AssemblyName, string LoaderMessages);
