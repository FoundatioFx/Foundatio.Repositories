# Migrations

Foundatio.Repositories provides a migration system for evolving your data schema over time. This guide covers creating and running migrations.

## Overview

Migrations allow you to:
- Transform existing documents when schema changes
- Run one-time data fixes
- Perform repeatable maintenance tasks
- Track migration history

## Migration Types

### MigrationType Enum

```csharp
public enum MigrationType
{
    Versioned,           // Run once, sequential, fails permanently on error
    VersionedAndResumable,  // Run once, sequential, auto-retry on failure
    Repeatable           // Run after versioned migrations, can run multiple times
}
```

| Type | Runs | On Failure | Use Case |
|------|------|------------|----------|
| `Versioned` | Once | Fails permanently | Schema changes |
| `VersionedAndResumable` | Once | Auto-retry | Long-running migrations |
| `Repeatable` | Multiple times | Retry | Maintenance tasks |

## Creating Migrations

### IMigration Interface

```csharp
public interface IMigration
{
    MigrationType MigrationType { get; }
    int? Version { get; }
    bool RequiresOffline { get; }
    Task RunAsync(MigrationContext context);
}
```

### Basic Migration

```csharp
public class AddDepartmentFieldMigration : IMigration
{
    private readonly IEmployeeRepository _repository;

    public AddDepartmentFieldMigration(IEmployeeRepository repository)
    {
        _repository = repository;
    }

    public MigrationType MigrationType => MigrationType.Versioned;
    public int? Version => 1;
    public bool RequiresOffline => false;

    public async Task RunAsync(MigrationContext context)
    {
        await _repository.PatchAllAsync(
            q => q.FieldEmpty(e => e.Department),
            new PartialPatch(new { Department = "General" }));
    }
}
```

### Using MigrationBase

```csharp
public class AddDepartmentFieldMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public AddDepartmentFieldMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.Versioned;
    }

    public override int? Version => 1;

    public override async Task RunAsync(MigrationContext context)
    {
        await _repository.PatchAllAsync(
            q => q.FieldEmpty(e => e.Department),
            new PartialPatch(new { Department = "General" }));
        
        _logger.LogInformation("Added default department to employees");
    }
}
```

### Resumable Migration

For long-running migrations that should resume on failure:

```csharp
public class BackfillDataMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public BackfillDataMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.VersionedAndResumable;
    }

    public override int? Version => 2;

    public override async Task RunAsync(MigrationContext context)
    {
        long processed = 0;
        
        await _repository.BatchProcessAsync(
            q => q.FieldEmpty(e => e.CalculatedField),
            async batch =>
            {
                foreach (var employee in batch.Documents)
                {
                    employee.CalculatedField = CalculateValue(employee);
                }
                await _repository.SaveAsync(batch.Documents);
                
                processed += batch.Documents.Count;
                _logger.LogInformation("Processed {Count} employees", processed);
                
                return true;  // Continue processing
            },
            o => o.PageLimit(100));
    }
}
```

### Repeatable Migration

For tasks that should run periodically:

```csharp
public class CleanupExpiredDataMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public CleanupExpiredDataMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.Repeatable;
    }

    public override int? Version => null;  // No version for repeatable

    public override async Task RunAsync(MigrationContext context)
    {
        var cutoffDate = DateTime.UtcNow.AddYears(-7);
        
        var deleted = await _repository.RemoveAllAsync(
            q => q.DateRange(null, cutoffDate, e => e.TerminationDate),
            o => o.IncludeSoftDeletes());
        
        _logger.LogInformation("Deleted {Count} expired employee records", deleted);
    }
}
```

## Running Migrations

### MigrationManager

```csharp
var manager = new MigrationManager(
    serviceProvider,
    migrationStateRepository,
    lockProvider,
    loggerFactory);

// Add the migrations in the assembly (each must be registered in dependency injection)
manager.AddMigrationsFromAssembly<AddDepartmentFieldMigration>();

// Run all pending migrations
var result = await manager.RunMigrationsAsync();

Console.WriteLine($"Success: {result == MigrationResult.Success}");
```

### Migration Result

```csharp
public enum MigrationResult
{
    Success,
    Failed,
    UnableToAcquireLock,
    Cancelled
}
```

On a fresh store, the manager records the highest configured numbered migration as complete. The first call to `RunMigrationsAsync()` runs registered repeatable migrations, including when they are the only migrations.

`UnableToAcquireLock` means the runner could not acquire the lock immediately. A failed renewal or a conflicting migration-state write returns `Failed`. The manager confirms ownership after the final state write before reporting success. Elasticsearch checks the sequence number and primary term from the runner's last read or write. It rejects a stale write even when both attempts use the same `MigrationState.Version`. Custom stores can supply equivalent write conditions through `IMigrationStateRepository.CreateRunOptions()`.

### Dependency Injection Setup

Register your migrations with one call. `AddMigrationsFromAssemblyContaining<T>()` (or `AddMigrationsFromAssembly(assembly)`) registers every public, non-abstract `IMigration` in that assembly as a singleton and also registers `MigrationManager`. These extensions are in the `Foundatio.Repositories.Extensions` namespace.

```csharp
using Foundatio.Repositories.Extensions;

// Register migration services
services.AddSingleton<IMigrationStateRepository, MigrationStateRepository>();
services.AddSingleton<ILockProvider>(new InMemoryLockProvider());

// Register all migrations in the assembly and the migration manager
services.AddMigrationsFromAssemblyContaining<AddDepartmentFieldMigration>();
```

`MigrationManager` uses the migrations registered in dependency injection, so there is no need to add them to the manager yourself.

- Calling the extension more than once is safe. Each migration is registered once, and calls for different assemblies are combined.
- Only the assembly you pass is scanned, and migration classes must be public. If no migrations are found, nothing is registered and `MigrationManager` logs a warning when it is first used.
- If an assembly has types that fail to load (for example, a missing optional dependency), the types that did load are still registered and `MigrationManager` logs a warning for that assembly. Add a test that asserts the migrations you expect are present in `IEnumerable<IMigration>` so a broken assembly fails the build.
- Two migrations with the same version are reported as an `ArgumentException` the first time `GetMigrationStatus` or `RunMigrationsAsync` is used.
- Migrations should be stateless. Each migration is registered both as `IMigration` and as its own type.

#### How `MigrationManager` finds migrations

On first use (`GetMigrationStatus` or `RunMigrationsAsync`, after the migration lock is acquired for a run), the manager picks its migrations once:

1. Migrations you added explicitly (`AddMigration`, `AddMigrationsFromAssembly`) win. Add them before first use, for example in the manager's registration factory or in `ElasticMigrationJobBase.Configure`. Adding a migration type that was already added is ignored.
2. Otherwise, the `IMigration` services registered in dependency injection are used.
3. If none are registered, the manager falls back to scanning every loaded assembly and logs a warning. **This fallback is deprecated.** It is slow, it requires each migration to be registered in dependency injection, and it is not trim or Native AOT safe. If you register your migrations only by their concrete type, register them as `IMigration` (or use the extension above) so they are found without the fallback.

After first use the list is frozen: `Migrations` is read-only, and calling any `AddMigration*` or `AddMigrationsFrom*` method throws an `InvalidOperationException`. Do not guard with `if (manager.Migrations.Count == 0) manager.AddMigrationsFromLoadedAssemblies();`, because reading `Migrations` already discovers and freezes the list; register your migrations with the extension above instead.

Calling `GetMigrationStatus` on a database that has never run migrations records the highest migration version as completed, because a new database does not need earlier migrations.

#### Manual registration

If you need full control, register the manager yourself and add migrations explicitly:

```csharp
services.AddTransient<AddDepartmentFieldMigration>();
services.AddTransient<BackfillDataMigration>();

services.AddSingleton<MigrationManager>(sp =>
{
    var manager = new MigrationManager(
        sp,
        sp.GetRequiredService<IMigrationStateRepository>(),
        sp.GetRequiredService<ILockProvider>(),
        sp.GetRequiredService<ILoggerFactory>());

    manager.AddMigration<AddDepartmentFieldMigration>();
    manager.AddMigration<BackfillDataMigration>();
    return manager;
});
```

### Running on Startup

```csharp
public class MigrationStartupAction : IStartupAction
{
    private readonly MigrationManager _migrationManager;
    private readonly ILogger _logger;

    public MigrationStartupAction(MigrationManager migrationManager, ILogger<MigrationStartupAction> logger)
    {
        _migrationManager = migrationManager;
        _logger = logger;
    }

    public async Task RunAsync(CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Running migrations...");
        
        var result = await _migrationManager.RunMigrationsAsync();
        
        if (result != MigrationResult.Success)
        {
            _logger.LogError("Migration failed: {Result}", result);
            throw new InvalidOperationException($"Migration failed: {result}");
        }
        
        _logger.LogInformation("Migrations completed successfully");
    }
}

// Register startup action
services.AddStartupAction<MigrationStartupAction>();
```

## Migration Context

The `MigrationContext` provides access to the migration lock, logger, and cancellation:

```csharp
public class MigrationContext
{
    public ILock Lock { get; }
    public ILogger Logger { get; }
    public CancellationToken CancellationToken { get; }
}
```

### Renewing Locks for Long-Running Migrations

For long-running migrations, you should periodically renew the lock to prevent it from expiring:

```csharp
public class LongRunningMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public LongRunningMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.VersionedAndResumable;
    }

    public override int? Version => 10;

    public override async Task RunAsync(MigrationContext context)
    {
        long processed = 0;
        
        await _repository.BatchProcessAsync(
            q => q.All(),
            async batch =>
            {
                // Process batch
                foreach (var employee in batch.Documents)
                {
                    employee.CalculatedField = CalculateValue(employee);
                }
                await _repository.SaveAsync(batch.Documents, o => o.Notifications(false));
                
                processed += batch.Documents.Count;
                
                // Renew lock every batch to prevent expiration
                await context.Lock.RenewAsync(TimeSpan.FromMinutes(30));
                
                context.Logger.LogInformation("Processed {Count} employees, lock renewed", processed);
                
                // Check for cancellation
                return !context.CancellationToken.IsCancellationRequested;
            },
            o => o.PageLimit(500));
    }
}
```

::: tip Lock Renewal Best Practices
- Renew the lock at regular intervals (e.g., every batch or every few minutes)
- The manager renews the migration lock before starting an attempt and before saving its outcome. If renewal fails, stop processing the batch. The manager returns `Failed` and leaves the record for the next lock holder.
- For `Versioned` migrations, you must manually renew if the migration takes longer than the lock timeout (30 minutes by default)
:::

An interrupted `VersionedAndResumable` or `Repeatable` migration can run again under a fresh lock. A started `Versioned` migration requires manual recovery. Make resumable work safe to repeat, since a batch can finish before the manager records completion.

### Using the Logger

The context provides a logger scoped to your migration class:

```csharp
public override async Task RunAsync(MigrationContext context)
{
    context.Logger.LogInformation("Starting migration...");
    
    try
    {
        await DoMigrationWorkAsync();
        context.Logger.LogInformation("Migration completed successfully");
    }
    catch (Exception ex)
    {
        context.Logger.LogError(ex, "Migration failed");
        throw;
    }
}
```

### Handling Cancellation

```csharp
public override async Task RunAsync(MigrationContext context)
{
    await _repository.BatchProcessAsync(
        query,
        async batch =>
        {
            // Check for cancellation
            context.CancellationToken.ThrowIfCancellationRequested();
            
            // Process batch...
            return true;
        });
}
```

## Migration Patterns

### Schema Migration

```csharp
public class RenameFieldMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public RenameFieldMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.Versioned;
    }

    public override int? Version => 3;

    public override async Task RunAsync(MigrationContext context)
    {
        // Copy old field to new field
        await _repository.PatchAllAsync(
            q => q.FieldHasValue(e => e.OldFieldName),
            new ScriptPatch(@"
                ctx._source.newFieldName = ctx._source.oldFieldName;
                ctx._source.remove('oldFieldName');
            "));
    }
}
```

### Data Transformation

```csharp
public class NormalizeEmailMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public NormalizeEmailMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.Versioned;
    }

    public override int? Version => 4;

    public override async Task RunAsync(MigrationContext context)
    {
        await _repository.PatchAllAsync(
            q => q.FieldHasValue(e => e.Email),
            new ScriptPatch("ctx._source.email = ctx._source.email.toLowerCase()"));
    }
}
```

### Backfill Calculated Fields

```csharp
public class BackfillFullNameMigration : MigrationBase
{
    private readonly IEmployeeRepository _repository;

    public BackfillFullNameMigration(IEmployeeRepository repository)
    {
        _repository = repository;
        MigrationType = MigrationType.VersionedAndResumable;
    }

    public override int? Version => 5;

    public override async Task RunAsync(MigrationContext context)
    {
        await _repository.BatchProcessAsync(
            q => q.FieldEmpty(e => e.FullName),
            async batch =>
            {
                foreach (var emp in batch.Documents)
                {
                    emp.FullName = $"{emp.FirstName} {emp.LastName}";
                }
                await _repository.SaveAsync(batch.Documents, o => o.Notifications(false));
                return true;
            },
            o => o.PageLimit(500));
    }
}
```

### Data Cleanup

```csharp
public class RemoveOrphanedRecordsMigration : MigrationBase
{
    private readonly IEmployeeRepository _employeeRepo;
    private readonly ICompanyRepository _companyRepo;

    public RemoveOrphanedRecordsMigration(
        IEmployeeRepository employeeRepo,
        ICompanyRepository companyRepo)
    {
        _employeeRepo = employeeRepo;
        _companyRepo = companyRepo;
        MigrationType = MigrationType.Repeatable;
    }

    public override async Task RunAsync(MigrationContext context)
    {
        // Find all company IDs
        var companies = await _companyRepo.GetAllAsync();
        var validCompanyIds = companies.Documents.Select(c => c.Id).ToHashSet();
        
        // Remove employees with invalid company IDs
        await _employeeRepo.BatchProcessAsync(
            q => q.All(),
            async batch =>
            {
                var orphaned = batch.Documents
                    .Where(e => !validCompanyIds.Contains(e.CompanyId))
                    .ToList();
                
                if (orphaned.Any())
                {
                    await _employeeRepo.RemoveAsync(orphaned);
                    _logger.LogInformation("Removed {Count} orphaned employees", orphaned.Count);
                }
                
                return true;
            });
    }
}
```

## Best Practices

### 1. Make Migrations Idempotent

```csharp
// Good: Check before modifying
await repository.PatchAllAsync(
    q => q.FieldEmpty(e => e.NewField),  // Only update if not set
    new PartialPatch(new { NewField = "default" }));

// Bad: Always update
await repository.PatchAllAsync(
    q => q.All(),
    new PartialPatch(new { NewField = "default" }));
```

### 2. Use Batch Processing for Large Datasets

```csharp
await repository.BatchProcessAsync(
    query,
    async batch =>
    {
        // Process in batches to avoid memory issues
        return true;
    },
    o => o.PageLimit(500));
```

### 3. Disable Notifications for Bulk Updates

```csharp
await repository.SaveAsync(documents, o => o.Notifications(false));
```

### 4. Log Progress

```csharp
long processed = 0;
await repository.BatchProcessAsync(query, async batch =>
{
    processed += batch.Documents.Count;
    _logger.LogInformation("Processed {Count} of {Total}", processed, batch.Total);
    return true;
});
```

### 5. Test Migrations

```csharp
[Fact]
public async Task Migration_Should_Update_Department()
{
    // Arrange
    var employee = await _repository.AddAsync(new Employee { Name = "Test" });
    var lock_ = await _lockProvider.AcquireAsync("test");
    
    // Act
    var migration = new AddDepartmentFieldMigration(_repository);
    await migration.RunAsync(new MigrationContext(lock_, _logger, CancellationToken.None));
    
    // Assert
    var updated = await _repository.GetByIdAsync(employee.Id);
    Assert.Equal("General", updated.Department);
}
```

## Next Steps

- [Index Management](/guide/index-management) - Schema versioning
- [Jobs](/guide/jobs) - Scheduled maintenance
- [Configuration](/guide/configuration) - Migration configuration
