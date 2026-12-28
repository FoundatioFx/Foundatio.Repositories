using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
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

    public void AddMigrationsFromLoadedAssemblies()
    {
        var migrationTypes = GetDerivedTypes<IMigration>(AppDomain.CurrentDomain.GetAssemblies());
        AddMigration(migrationTypes);
    }

    public void AddMigrationsFromAssembly(Assembly assembly)
    {
        var migrationTypes = GetDerivedTypes<IMigration>(new[] { assembly });
        AddMigration(migrationTypes);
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
            throw new ArgumentException($"Unable to get instance of type '{migrationType.Name}'. Please ensure it's registered in Dependency Injection.", nameof(migrationType));

        if (migrationInstance is not IMigration migration)
            throw new ArgumentException($"Type '{migrationType.Name}' must implement interface '{nameof(IMigration)}'.", nameof(migrationType));

        var versionedMigrations = _migrations.Where(m => m.MigrationType != MigrationType.Repeatable && m.Version.HasValue);
        if (migration.Version.HasValue && versionedMigrations.Any(m => m.Version is { } v && v == migration.Version))
            throw new ArgumentException($"Duplicate migration version detected for '{migrationType.Name}'", nameof(migrationType));

        _migrations.Add(migration);
    }

    public void AddMigration(IEnumerable<Type> migrationTypes)
    {
        foreach (var migrationType in migrationTypes)
            AddMigration(migrationType);
    }

    public ICollection<IMigration> Migrations => _migrations;

    /// <summary>
    /// Runs pending migrations while holding the migration lock.
    /// </summary>
    /// <remarks>
    /// On a store with no migration history, the highest version is recorded as completed without running any versioned
    /// migrations, and a warning lists the versions that weren't run. Repeatable migrations still run.
    /// </remarks>
    public async Task<MigrationResult> RunMigrationsAsync(CancellationToken cancellationToken = default)
    {
        if (Migrations.Count == 0)
            AddMigrationsFromLoadedAssemblies();

        var migrationsLock = await _lockProvider.AcquireAsync("migration-manager", TimeSpan.FromMinutes(30), TimeSpan.Zero).AnyContext();
        if (migrationsLock == null)
            return MigrationResult.UnableToAcquireLock;

        try
        {
            var migrationStatus = await GetMigrationStatus().AnyContext();
            if (migrationStatus.Baseline is not null)
                await SaveBaselineAsync(migrationStatus.Baseline).AnyContext();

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

                await MarkMigrationStartedAsync(migrationInfo).AnyContext();

                try
                {
                    var context = new MigrationContext(migrationsLock, _loggerFactory.CreateLogger(migrationInfo.Migration.GetType()), cancellationToken);
                    if (migrationInfo.Migration.MigrationType != MigrationType.Versioned)
                        await _resiliencePolicy.ExecuteAsync(async ct =>
                        {
                            await migrationsLock.RenewAsync(TimeSpan.FromMinutes(30)).AnyContext();
                            if (ct.IsCancellationRequested)
                                return MigrationResult.Cancelled;

                            await migrationInfo.Migration.RunAsync(context).AnyContext();
                            return MigrationResult.Success;
                        }, cancellationToken).AnyContext();
                    else
                        await migrationInfo.Migration.RunAsync(context).AnyContext();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed running migration {Id}", migrationInfo.Migration.GetId());

                    Debug.Assert(migrationInfo.State is not null, "State is set by MarkMigrationStartedAsync before try block");
                    migrationInfo.State.ErrorMessage = ex.Message;
                    await _migrationStatusRepository.SaveAsync(migrationInfo.State).AnyContext();

                    return MigrationResult.Failed;
                }

                await MarkMigrationCompleteAsync(migrationInfo).AnyContext();

                // renew migration lock
                await migrationsLock.RenewAsync(TimeSpan.FromMinutes(30)).AnyContext();
            }
        }
        finally
        {
            await migrationsLock.ReleaseAsync().AnyContext();
        }

        return MigrationResult.Success;
    }

    private async Task SaveBaselineAsync(MigrationState baseline)
    {
        await _migrationStatusRepository.SaveAsync(baseline).AnyContext();

        var versions = Migrations.Where(m => m.MigrationType != MigrationType.Repeatable && m.Version.HasValue).Select(m => m.Version).Order();
        _logger.LogWarning("No migration history was found, so version {Version} was recorded as completed without running these versions: {SkippedVersions}. This is expected on a new store, but a store that already has data may need them.", baseline.Version, String.Join(", ", versions));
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
    /// On a store with no migration history, <see cref="MigrationStatus.CurrentVersion"/> is the highest version, which
    /// <see cref="RunMigrationsAsync"/> will record as completed. Until then, <see cref="MigrationStatus.NeedsMigration"/> is <c>true</c>.
    /// </remarks>
    public async Task<MigrationStatus> GetMigrationStatus()
    {
        var migrations = Migrations.OrderBy(m => m.Version).ToList();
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
        if (migrationStates.Count is 0 && versioned.Length > 0)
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
            currentVersion = completedVersionedMigrations.Max(m => m.Version);

        var pendingMigrations = new List<MigrationInfo>();
        pendingMigrations.AddRange(versioned.Where(m => m.Migration.Version!.Value > currentVersion).OrderBy(m => m.Migration.Version!.Value));

        // repeatable migrations that haven't run or have a newer version
        pendingMigrations.AddRange(migrationInfos.Where(i => i.Migration.MigrationType == MigrationType.Repeatable && (i.State == null || i.State.Version < i.Migration.Version)));

        return new MigrationStatus(pendingMigrations, currentVersion) { Baseline = baseline };
    }

    private IEnumerable<Type> GetDerivedTypes<TAction>(IList<Assembly>? assemblies = null)
    {
        if (assemblies == null || assemblies.Count == 0)
            assemblies = AppDomain.CurrentDomain.GetAssemblies();

        var types = new List<Type>();
        foreach (var assembly in assemblies)
        {
            try
            {
                types.AddRange(from type in assembly.GetTypes() where type.IsClass && !type.IsNotPublic && !type.IsAbstract && typeof(TAction).IsAssignableFrom(type) select type);
            }
            catch (ReflectionTypeLoadException ex)
            {
                string loaderMessages = String.Join(", ", (ex.LoaderExceptions ?? []).OfType<Exception>().Select(le => le.Message));
                _logger.LogInformation(ex, "Unable to search types from assembly {Assembly} for plugins of type {PluginType}: {LoaderMessages}", assembly.FullName, typeof(TAction).Name, loaderMessages);
            }
        }

        return types;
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
