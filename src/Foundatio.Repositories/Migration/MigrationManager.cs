using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Lock;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Resilience;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Migrations;

public class MigrationManager
{
    protected readonly IServiceProvider _serviceProvider;
    protected readonly IMigrationStateRepository _migrationStatusRepository;
    protected readonly ILockProvider _lockProvider;
    protected readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    protected readonly IResiliencePolicy _resiliencePolicy;
    protected readonly TimeProvider _timeProvider;
    protected readonly ILoggerFactory _loggerFactory;
    protected readonly ILogger _logger;
    protected readonly List<IMigration> _migrations = new();
    private IReadOnlyCollection<IMigration>? _registeredMigrations;
    private bool _hasLoggedIgnoredMigrations;

    public MigrationManager(IServiceProvider serviceProvider, IMigrationStateRepository migrationStatusRepository, ILockProvider lockProvider, ILoggerFactory loggerFactory)
    {
        _serviceProvider = serviceProvider;
        _timeProvider = serviceProvider.GetService<TimeProvider>() ?? TimeProvider.System;
        _migrationStatusRepository = migrationStatusRepository;
        _lockProvider = lockProvider;
        _loggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = _loggerFactory.CreateLogger<MigrationManager>();

        _resiliencePolicyProvider = serviceProvider.GetService<IResiliencePolicyProvider>() ?? new ResiliencePolicyProvider();
        _resiliencePolicy = _resiliencePolicyProvider.GetPolicy<MigrationManager>(fallback => fallback.WithMaxAttempts(3).WithDelay(TimeSpan.Zero), _logger, _timeProvider);
    }

    /// <summary>
    /// Adds every public migration in the loaded assemblies. Each one must be registered in dependency injection by its own type.
    /// </summary>
    /// <exception cref="ReflectionTypeLoadException">Some types can't be loaded in an assembly that has migrations, so one could be missed.</exception>
    public void AddMigrationsFromLoadedAssemblies()
    {
        var assemblies = GetCandidateAssemblies().Where(a => GetLoadableMigrationTypes(a).Any(t => t.IsVisible));
        AddMigration(assemblies.SelectMany(GetPublicMigrationTypes).ToList());
    }

    /// <summary>
    /// Adds every public migration in the assembly. Each one must be registered in dependency injection by its own type.
    /// </summary>
    /// <exception cref="ReflectionTypeLoadException">Some types in the assembly can't be loaded, so a migration could be missed.</exception>
    public void AddMigrationsFromAssembly(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        AddMigration(GetPublicMigrationTypes(assembly));
    }

    public void AddMigrationsFromAssembly<T>() where T : IMigration
    {
        AddMigrationsFromAssembly(typeof(T).Assembly);
    }

    public void AddMigration<T>() where T : IMigration
    {
        AddMigration(typeof(T));
    }

    public void AddMigration(Type migrationType)
    {
        if (migrationType == null)
            throw new ArgumentNullException(nameof(migrationType));

        object? migrationInstance = _serviceProvider.GetService(migrationType);
        if (migrationInstance == null)
            throw new ArgumentException($"Unable to get instance of type '{migrationType.Name}'. Please ensure it's registered in Dependency Injection by its own type.", nameof(migrationType));

        if (migrationInstance is not IMigration migration)
            throw new ArgumentException($"Type '{migrationType.Name}' must implement interface '{nameof(IMigration)}'.", nameof(migrationType));

        lock (_migrations)
        {
            var versionedMigrations = _migrations.Where(m => m.MigrationType != MigrationType.Repeatable && m.Version.HasValue);
            if (migration.MigrationType != MigrationType.Repeatable && migration.Version.HasValue && versionedMigrations.Any(m => m.Version is { } v && v == migration.Version))
                throw new ArgumentException($"Duplicate migration version detected for '{migrationType.Name}'", nameof(migrationType));

            _migrations.Add(migration);
        }
    }

    /// <summary>
    /// Adds the migrations, or none of them if one can't be added.
    /// </summary>
    public void AddMigration(IEnumerable<Type> migrationTypes)
    {
        ArgumentNullException.ThrowIfNull(migrationTypes);

        lock (_migrations)
        {
            int count = _migrations.Count;
            try
            {
                foreach (var migrationType in migrationTypes)
                    AddMigration(migrationType);
            }
            catch
            {
                // the next run would treat a partial list as complete and skip the rest
                _migrations.RemoveRange(count, _migrations.Count - count);
                throw;
            }
        }
    }

    /// <summary>
    /// The migrations added to this manager. While it is empty, the <see cref="IMigration"/> services registered in
    /// dependency injection are used. They are not listed here.
    /// </summary>
    public ICollection<IMigration> Migrations => _migrations;

    /// <summary>
    /// Runs pending migrations while holding the migration lock, which is renewed in the background. If another runner may
    /// have taken over, the run stops with <see cref="MigrationResult.Failed"/> and leaves the interrupted migration marked as started.
    /// </summary>
    /// <remarks>
    /// Loaded assemblies are scanned for migrations only if none were added to this manager or registered in
    /// dependency injection as <see cref="IMigration"/>. On a store with no migration history, the highest version is
    /// recorded as completed without running any versioned migrations. Both log a warning.
    /// </remarks>
    public async Task<MigrationResult> RunMigrationsAsync(CancellationToken cancellationToken = default)
    {
        var migrationsLock = await MigrationLock.TryAcquireAsync(_lockProvider, _migrationStatusRepository, _timeProvider, _logger).AnyContext();
        if (migrationsLock is null)
            return MigrationResult.UnableToAcquireLock;

        try
        {
            var migrations = GetMigrations();
            if (migrations.Count == 0)
            {
                _logger.LogWarning("No migrations were added or registered as IMigration, so the loaded assemblies are scanned for public ones. A migration in an assembly that isn't loaded yet will not run. Register migrations with services.AddMigrationsFromAssembly(...) instead.");
                AddMigrationsFromLoadedAssemblies();
                migrations = GetMigrations();
            }

            var migrationStatus = await GetMigrationStatusAsync(migrations).AnyContext();
            if (migrationStatus.Baseline is not null)
                await SaveBaselineAsync(migrationStatus.Baseline, migrations).AnyContext();

            if (!migrationStatus.NeedsMigration)
                return MigrationResult.Success;

            foreach (var migrationInfo in migrationStatus.PendingMigrations)
            {
                if (cancellationToken.IsCancellationRequested)
                    return MigrationResult.Cancelled;

                // stuck on non-resumable versioned migration, must be manually fixed
                if (migrationInfo.Migration.MigrationType == MigrationType.Versioned && migrationInfo.State != null && migrationInfo.State.StartedUtc > DateTime.MinValue)
                {
                    _logger.LogError("Migration {Id} failed to complete and cannot be resumed, please correct the error and then delete the migration record to make it run again", migrationInfo.Migration.GetId());
                    return MigrationResult.Failed;
                }

                var result = await RunMigrationAsync(migrationInfo, migrationsLock, cancellationToken).AnyContext();
                if (result is not MigrationResult.Success)
                    return result;
            }
        }
        catch (LockException ex)
        {
            _logger.LogError(ex, "Stopped running migrations: {Message}", ex.Message);
            return MigrationResult.Failed;
        }
        finally
        {
            await migrationsLock.ReleaseAsync().AnyContext();
        }

        return MigrationResult.Success;
    }

    private async Task SaveBaselineAsync(MigrationState baseline, IEnumerable<IMigration> migrations)
    {
        await _migrationStatusRepository.SaveAsync(baseline).AnyContext();

        var versions = migrations.Where(m => m.MigrationType != MigrationType.Repeatable && m.Version.HasValue).Select(m => m.Version).Order();
        _logger.LogWarning("No migration history was found, so version {Version} was recorded as completed without running these versions: {SkippedVersions}. This is expected on a new store, but a store that already has data may need them.", baseline.Version, String.Join(", ", versions));
    }

    /// <remarks>
    /// Renews the lock before each write, so that it can't overwrite the state of a runner that took over.
    /// </remarks>
    private async Task<MigrationResult> RunMigrationAsync(MigrationInfo info, MigrationLock migrationsLock, CancellationToken cancellationToken)
    {
        migrationsLock.CurrentMigration = info;
        await migrationsLock.RenewAsync().AnyContext();
        await MarkMigrationStartedAsync(info).AnyContext();

        try
        {
            await migrationsLock.RunWithRenewalAsync(() => ExecuteMigrationAsync(info.Migration, migrationsLock, cancellationToken)).AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed running migration {Id}: {Message}", info.Migration.GetId(), ex.Message);

            await migrationsLock.RenewAsync().AnyContext();
            Debug.Assert(info.State is not null, "State is set by MarkMigrationStartedAsync before try block");
            info.State.ErrorMessage = ex.Message;
            await _migrationStatusRepository.SaveAsync(info.State).AnyContext();

            return MigrationResult.Failed;
        }

        await migrationsLock.RenewAsync().AnyContext();
        await MarkMigrationCompleteAsync(info).AnyContext();
        return MigrationResult.Success;
    }

    private async Task ExecuteMigrationAsync(IMigration migration, MigrationLock migrationsLock, CancellationToken cancellationToken)
    {
        using var stopSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, migrationsLock.LostToken);
        var context = new MigrationContext(migrationsLock, _loggerFactory.CreateLogger(migration.GetType()), stopSource.Token);

        if (migration.MigrationType != MigrationType.Versioned)
            await _resiliencePolicy.ExecuteAsync(async ct =>
            {
                await migrationsLock.RenewAsync().AnyContext();
                if (ct.IsCancellationRequested)
                    return MigrationResult.Cancelled;

                await migration.RunAsync(context).AnyContext();
                return MigrationResult.Success;
            }, stopSource.Token).AnyContext();
        else
            await migration.RunAsync(context).AnyContext();
    }

    private Task MarkMigrationStartedAsync(MigrationInfo info)
    {
        _logger.LogInformation("Starting migration {Id}...", info.Migration.GetId());
        if (info.State == null)
        {
            info.State = new MigrationState
            {
                Id = info.Migration.GetId()!,
                MigrationType = info.Migration.MigrationType,
                Version = info.Migration.Version ?? 0,
                StartedUtc = _timeProvider.GetUtcNow().UtcDateTime
            };

            return _migrationStatusRepository.AddAsync(info.State);
        }
        else
        {
            info.State.StartedUtc = _timeProvider.GetUtcNow().UtcDateTime;
            info.State.CompletedUtc = null;
            info.State.Version = info.Migration.Version ?? 0;
            return _migrationStatusRepository.SaveAsync(info.State);
        }
    }

    private async Task MarkMigrationCompleteAsync(MigrationInfo info)
    {
        Debug.Assert(info.State is not null, "State is set by MarkMigrationStartedAsync");
        info.State.CompletedUtc = _timeProvider.GetUtcNow().UtcDateTime;
        info.State.ErrorMessage = null;
        await _migrationStatusRepository.SaveAsync(info.State).AnyContext();
        _logger.LogInformation("Completed migration {Id}", info.State.Id);
    }

    /// <summary>
    /// Gets the current version and the pending migrations without changing the store.
    /// </summary>
    /// <remarks>
    /// Loaded assemblies are not scanned, so migrations registered only by their own type are not included until they
    /// are added to this manager or found by <see cref="RunMigrationsAsync"/>.
    /// </remarks>
    public async Task<MigrationStatus> GetMigrationStatus()
    {
        var migrations = GetMigrations();
        return await GetMigrationStatusAsync(migrations).AnyContext();
    }

    private async Task<MigrationStatus> GetMigrationStatusAsync(IEnumerable<IMigration> configuredMigrations)
    {
        var migrations = configuredMigrations.OrderBy(m => m.Version).ToList();
        string[] migrationIds = migrations.Select(m => m.GetId()!).ToArray();

        // get by id to ensure latest document versions
        var migrationStatesByIds = await _migrationStatusRepository.GetByIdsAsync(migrationIds).AnyContext();
        var migrationStates = migrationStatesByIds.ToList();

        // get all to add any additional migrations that are not configured
        var otherMigrationStates = await _migrationStatusRepository.GetAllAsync(o => o.PageLimit(1000)).AnyContext();
        migrationStates.AddRange(otherMigrationStates.Documents.Where(m => !migrationStates.Any(s => String.Equals(s.Id, m.Id, StringComparison.Ordinal))));

        var migrationInfos = migrations.Select(m => new MigrationInfo
        {
            Migration = m,
            State = migrationStates.FirstOrDefault(s => s.Id.Equals(m.GetId()))
        }).ToList();

        var versioned = migrationInfos.Where(i => i.Migration.MigrationType != MigrationType.Repeatable && i.Migration.Version.HasValue).ToArray();

        // if migrations have never run before, RunMigrationsAsync marks highest version as completed
        MigrationState? baseline = null;
        if (migrationStates.Count == 0 && versioned.Length > 0)
        {
            var now = _timeProvider.GetUtcNow().UtcDateTime;
            int max = versioned.Max(v => v.Migration.Version!.Value);
            baseline = new MigrationState
            {
                Id = max.ToString(),
                Version = max,
                MigrationType = MigrationType.Versioned,
                StartedUtc = now,
                CompletedUtc = now
            };

            migrationStates.Add(baseline);
        }

        var completedVersionedMigrations = migrationStates.Where(i => i.MigrationType != MigrationType.Repeatable && i.CompletedUtc.HasValue).ToList();
        int currentVersion = -1;
        if (completedVersionedMigrations.Count > 0)
        {
            currentVersion = completedVersionedMigrations.Max(m => m.Version);
            LogMissedVersions(versioned, completedVersionedMigrations.Min(m => m.Version), currentVersion);
        }

        var pendingMigrations = new List<MigrationInfo>();
        pendingMigrations.AddRange(versioned.Where(m => m.Migration.Version!.Value > currentVersion).OrderBy(m => m.Migration.Version!.Value));

        // repeatable migrations that haven't completed or have a newer version
        pendingMigrations.AddRange(migrationInfos.Where(i => i.Migration.MigrationType == MigrationType.Repeatable && (i.State?.CompletedUtc is null || i.State.Version < i.Migration.Version)));

        return new MigrationStatus(pendingMigrations, currentVersion) { Baseline = baseline };
    }

    /// <remarks>
    /// Versions below the first recorded one were left out on purpose, because the store had no migration history.
    /// </remarks>
    private void LogMissedVersions(IEnumerable<MigrationInfo> versioned, int firstVersion, int currentVersion)
    {
        var missedVersions = versioned
            .Where(i => i.Migration.Version > firstVersion && i.Migration.Version < currentVersion && i.State?.CompletedUtc is null)
            .Select(i => i.Migration.Version)
            .ToList();
        if (missedVersions.Count > 0)
            _logger.LogWarning("These versions never completed and will not run, because version {CurrentVersion} is already recorded: {MissedVersions}. Give a migration a higher version to run it.", currentVersion, String.Join(", ", missedVersions));
    }

    private IReadOnlyCollection<IMigration> GetMigrations()
    {
        lock (_migrations)
        {
            if (_migrations.Count == 0)
                return _registeredMigrations ??= GetRegisteredMigrations();

            LogIgnoredMigrations();
            return _migrations.ToList();
        }
    }

    private List<IMigration> GetRegisteredMigrations()
    {
        // the same instance can be registered more than once
        var migrations = GetMigrationServices().Distinct().ToList();
        if (migrations.Count > 0)
        {
            CheckForDuplicates(migrations);
            CheckForSkippedMigrations(migrations);
        }

        return migrations;
    }

    private IEnumerable<IMigration> GetMigrationServices()
    {
        return _serviceProvider.GetService<IEnumerable<IMigration>>() ?? [];
    }

    private static void CheckForDuplicates(IEnumerable<IMigration> migrations)
    {
        var duplicates = migrations
            .Where(IsEnabled)
            .GroupBy(m => m.GetId(), m => m.GetType())
            .FirstOrDefault(g => g.Count() > 1);
        if (duplicates is not null)
            throw new ArgumentException($"Duplicate migration {duplicates.Key} detected for {GetNames(duplicates)}");
    }

    private void CheckForSkippedMigrations(IEnumerable<IMigration> migrations)
    {
        var skipped = new List<Type>();
        foreach (var type in GetCandidateAssemblies().SelectMany(GetLoadableMigrationTypes).Except(migrations.Select(m => m.GetType())))
        {
            if (_serviceProvider.GetService(type) is IMigration migration ? IsEnabled(migration) : type.IsVisible)
                skipped.Add(type);
            else if (!type.IsVisible)
                _logger.LogWarning("Migration {Migration} is not public and not registered as IMigration, so it will not run", type.Name);
        }

        if (skipped.Count > 0)
            throw new InvalidOperationException($"These migrations are not registered as {nameof(IMigration)} and would be skipped: {GetNames(skipped)}. "
                + $"Register them as {nameof(IMigration)}, or register every public migration in an assembly with services.AddMigrationsFromAssembly(...).");
    }

    private void LogIgnoredMigrations()
    {
        if (_hasLoggedIgnoredMigrations)
            return;

        _hasLoggedIgnoredMigrations = true;
        try
        {
            var ignored = GetMigrationServices()
                .ExceptBy(_migrations.Select(GetKey), GetKey)
                .Where(IsEnabled)
                .Select(m => m.GetType())
                .ToList();
            if (ignored.Count > 0)
                _logger.LogWarning("Only migrations added to the migration manager will run, ignoring these registered migrations: {Migrations}", GetNames(ignored));
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Unable to check for registered migrations that will not run: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Gets the loaded assemblies that reference this one, directly or through another assembly. No other assembly can
    /// contain a migration, and loading every type in every assembly is slow.
    /// </summary>
    private static IReadOnlyCollection<Assembly> GetCandidateAssemblies()
    {
        var assemblies = AppDomain.CurrentDomain.GetAssemblies();

        // Native AOT can't read assembly references
        if (!RuntimeFeature.IsDynamicCodeSupported)
            return assemblies;

        var referencedBy = assemblies
            .SelectMany(a => a.GetReferencedAssemblies(), (assembly, reference) => (assembly, reference.Name))
            .ToLookup(r => r.Name, r => r.assembly);

        var found = new List<Assembly> { typeof(IMigration).Assembly };
        for (int i = 0; i < found.Count; i++)
            found.AddRange(referencedBy[found[i].GetName().Name].Except(found).ToList());

        return found;
    }

    internal static IEnumerable<Type> GetPublicMigrationTypes(Assembly assembly)
    {
        return assembly.GetTypes().Where(t => t.IsVisible && IsMigration(t));
    }

    private IEnumerable<Type> GetLoadableMigrationTypes(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes().Where(IsMigration);
        }
        catch (ReflectionTypeLoadException ex)
        {
            _logger.LogWarning(ex, "Unable to load all types from assembly {Assembly}. A migration that can't be loaded will not run: {Message}", assembly.FullName, ex.Message);
            return ex.Types.OfType<Type>().Where(IsMigration);
        }
    }

    private static bool IsMigration(Type type)
    {
        return type.IsClass && !type.IsAbstract && !type.ContainsGenericParameters && typeof(IMigration).IsAssignableFrom(type);
    }

    private static bool IsEnabled(IMigration migration)
    {
        return migration.MigrationType == MigrationType.Repeatable || migration.Version.HasValue;
    }

    private static (Type Type, string? Id) GetKey(IMigration migration)
    {
        return (migration.GetType(), migration.GetId());
    }

    private static string GetNames(IEnumerable<Type> types)
    {
        return String.Join(", ", types.Select(t => t.Name));
    }
}

public enum MigrationResult
{
    Success,
    Failed,
    UnableToAcquireLock,
    Cancelled
}

[DebuggerDisplay("Type: {Migration.MigrationType} Version {Migration.Version}")]
public record MigrationInfo
{
    public required IMigration Migration { get; init; }
    public MigrationState? State { get; set; }
}

public class MigrationStatus
{
    public MigrationStatus(IReadOnlyCollection<MigrationInfo>? pendingMigrations, int currentVersion)
    {
        PendingMigrations = pendingMigrations ?? EmptyReadOnly<MigrationInfo>.Collection;
        CurrentVersion = currentVersion;
    }

    public IReadOnlyCollection<MigrationInfo> PendingMigrations { get; }
    public int CurrentVersion { get; }

    /// <summary>
    /// Whether <see cref="MigrationManager.RunMigrationsAsync"/> needs to be called. This is also <c>true</c> with no
    /// pending migrations on a store that has no migration history, because the current version isn't recorded yet.
    /// </summary>
    public bool NeedsMigration => PendingMigrations.Count > 0 || Baseline is not null;
    public bool RequiresOffline => PendingMigrations.Any(m => m.Migration.RequiresOffline);

    /// <summary>
    /// The state to record on a store that has no migration history.
    /// </summary>
    internal MigrationState? Baseline { get; init; }
}
