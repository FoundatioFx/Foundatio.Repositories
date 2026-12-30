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
// Register every public migration in the assembly, see Dependency Injection Setup for the other services
services.AddMigrationsFromAssembly(typeof(AddDepartmentFieldMigration).Assembly);
services.AddSingleton<MigrationManager>();

// Run all pending migrations
var manager = serviceProvider.GetRequiredService<MigrationManager>();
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

Only one runner can hold the migration lock. A second runner returns `UnableToAcquireLock` without waiting. A runner that loses the lock returns `Failed` and does not record a result, so it can't overwrite the state of the runner that took over. The interrupted migration stays marked as started: `VersionedAndResumable` and `Repeatable` migrations run again on the next call, while a `Versioned` migration won't run again until you check its data and delete its migration record.

### Dependency Injection Setup

```csharp
// MyElasticConfiguration adds the index with AddIndex(Migrations = new MigrationIndex(this))
services.AddSingleton<MigrationIndex>(sp =>
{
    var configuration = sp.GetRequiredService<MyElasticConfiguration>();
    return configuration.Migrations;
});
services.AddSingleton<IMigrationStateRepository, MigrationStateRepository>();

// Use a cache client and message bus that all instances share, such as Redis, when you run more than one
services.AddSingleton<ICacheClient>(new InMemoryCacheClient());
services.AddSingleton<IMessageBus>(new InMemoryMessageBus());
services.AddSingleton<ILockProvider>(sp => new CacheLockProvider(
    sp.GetRequiredService<ICacheClient>(),
    sp.GetRequiredService<IMessageBus>()));

// Register every public migration in the assembly
services.AddMigrationsFromAssembly(typeof(AddDepartmentFieldMigration).Assembly);

services.AddSingleton<MigrationManager>();
```

`AddMigrationsFromAssembly` skips migrations that aren't public. It throws if some types in the assembly can't be loaded, because a migration could be among them. In those cases, or when the app is trimmed or uses Native AOT, register each migration yourself:

```csharp
services.AddSingleton<IMigration, AddDepartmentFieldMigration>();
services.AddSingleton<IMigration, BackfillDataMigration>();
```

If a migration depends on a scoped service, register it and the manager as scoped, and resolve the manager from a scope. Register the migration before calling `AddMigrationsFromAssembly`, which skips types that are already registered as `IMigration`:

```csharp
services.AddScoped<IMigration, BackfillDataMigration>();
services.AddMigrationsFromAssembly(typeof(BackfillDataMigration).Assembly);
services.AddScoped<MigrationManager>();
```

`MigrationManager` uses the first of these that has any migrations:

1. Migrations added to the manager, for example with `manager.AddMigration<T>()` or in `ElasticMigrationJobBase.Configure`. These must be registered by their own type, not as `IMigration`. Registered migrations that weren't added don't run, and a warning names them.
2. `IMigration` services. `GetMigrationStatus` and `RunMigrationsAsync` throw if a loaded assembly has a public migration that isn't registered as `IMigration`, because it would never run once a higher version completes. A migration that isn't public also throws if it is registered only by its own type; otherwise a warning names it. A versioned migration without a `Version` is disabled, so registering it only by its own type is fine. Two registered migrations with the same version also throw. A decorator hides the type of the migration in it, so decorate only a migration that isn't public and isn't registered by its own type, and ignore the warning that names it. `manager.Migrations` doesn't list registered services.
3. Migrations found by scanning the loaded assemblies: public ones, and those nested in another type even if they aren't public. This is a fallback for existing apps and logs a warning, because a migration in an assembly that isn't loaded yet will not run. Each one must be registered by its own type. Other internal migrations don't run, and a warning names them. Only `RunMigrationsAsync` does this scan, so `GetMigrationStatus` reports no migrations before the first run. The scan throws if it finds migrations in an assembly that has types that can't be loaded. If none of the types that did load is a public or nested migration, it skips the assembly, and logs a warning if that assembly references Foundatio.Repositories.

Versions never run out of order. If a version never completed although a lower and a higher one did, for example because it was registered too late, a warning names it. Give that migration a higher version to run it.

### New Stores

On a store with no migration history, `RunMigrationsAsync` records the highest version as completed without running any versioned migrations, then runs the repeatable ones. A warning lists the versions that weren't run. `GetMigrationStatus` returns that version as `CurrentVersion` but never records it. Until it is recorded, `NeedsMigration` is `true` even if `PendingMigrations` is empty, because it lists only the repeatable migrations. Check `NeedsMigration` instead of `PendingMigrations` to decide whether to run migrations.

::: warning Call `RunMigrationsAsync` on the first deployment
Versioned migrations you add later run only if an earlier version was recorded first. If the first call to `RunMigrationsAsync` comes after the store already has data, every versioned migration that exists at that point is treated as completed.
:::

To run every versioned migration on a store that already has data, record version 0 before the first run. If the warning was already logged, also delete the migration record of the version it recorded.

```csharp
await migrationStateRepository.AddAsync(new MigrationState
{
    Id = "0",
    MigrationType = MigrationType.Versioned,
    StartedUtc = DateTime.UtcNow,
    CompletedUtc = DateTime.UtcNow
});
```

### Upgrading from 8.0.1 or Earlier

- **Run the migrations once after the first deployment on a new store.** `GetMigrationStatus` used to record the highest version there, and now only `RunMigrationsAsync` does. If an app only reads the status, or runs migrations only when `PendingMigrations` isn't empty, versions added later are recorded as completed without running. See [New Stores](#new-stores).
- **Migrations registered as `IMigration` are now used instead of the scan.** If there are any, every public migration has to be registered as `IMigration`, each type once. Otherwise reading the status and running the migrations throw. Migrations registered only by their own type are still found by the scan.
- **An assembly that has migrations and types that can't be loaded now throws.** The scan used to skip all of its migrations.
- On a new store, repeatable migrations run in the first `RunMigrationsAsync` call instead of the second.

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

### Long-Running Migrations

The `MigrationManager` renews the 30 minute migration lock every minute while a migration runs, so migrations don't have to call `context.Lock.RenewAsync`. Calling it is harmless and always renews for 30 minutes. If another runner may have taken over, it cancels `context.CancellationToken`. Check the token regularly so the migration stops:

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
                // Stop if another runner took over
                context.CancellationToken.ThrowIfCancellationRequested();
                
                // Process batch
                foreach (var employee in batch.Documents)
                {
                    employee.CalculatedField = CalculateValue(employee);
                }
                await _repository.SaveAsync(batch.Documents, o => o.Notifications(false));
                
                processed += batch.Documents.Count;
                context.Logger.LogInformation("Processed {Count} employees", processed);
                
                return true;
            },
            o => o.PageLimit(500));
    }
}
```

::: tip When the lock counts as lost
- If the lock cache can't be reached, the migration keeps running until the lock is about to expire
- If the lock expired but no other runner started the migration, the manager takes the lock again and the migration carries on
- Otherwise the lock is lost, and nothing the migration does after that is recorded, even if it finishes
:::

::: warning Migrations that hang
A migration that hangs keeps the lock for as long as its process runs, and other runners return `UnableToAcquireLock`. Cancelling the run only stops a migration that checks `context.CancellationToken`, so an ordinary shutdown can wait for one that doesn't. End the process to free the lock: if it is killed, the lock expires after at most 30 minutes.
:::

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
