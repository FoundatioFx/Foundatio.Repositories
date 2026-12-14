using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Lock;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Resilience;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Migrations;

public class MigrationManager
{
    private static readonly TimeSpan _leaseDuration = TimeSpan.FromMinutes(30);

    protected readonly IServiceProvider _serviceProvider;
    protected readonly IMigrationStateRepository _migrationStatusRepository;
    protected readonly ILockProvider _lockProvider;
    protected readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    protected readonly IResiliencePolicy _resiliencePolicy;
    protected readonly TimeProvider _timeProvider;
    protected readonly ILoggerFactory _loggerFactory;
    protected readonly ILogger _logger;
    protected readonly List<IMigration> _migrations = new();
    private readonly Lazy<ICollection<IMigration>> _frozenMigrations;

    public MigrationManager(IServiceProvider serviceProvider, IMigrationStateRepository migrationStatusRepository, ILockProvider lockProvider, ILoggerFactory loggerFactory)
    {
        _frozenMigrations = new Lazy<ICollection<IMigration>>(DiscoverMigrations);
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
    /// Adds every public <see cref="IMigration"/> found in any loaded assembly. Each migration must be registered in
    /// dependency injection.
    /// </summary>
    /// <remarks>
    /// This scans and reflects over every loaded assembly, which is slow and is not trim or Native AOT safe.
    /// It is used implicitly only as a deprecated fallback when no migrations were registered. Prefer
    /// <c>services.AddMigrationsFromAssembly(...)</c>, <see cref="AddMigrationsFromAssembly(Assembly)"/> or
    /// <see cref="AddMigration{T}"/> instead.
    /// </remarks>
    public void AddMigrationsFromLoadedAssemblies()
    {
        ThrowIfFrozen();
        AddMigration(GetMigrationTypes(GetLoadedAssemblies()));
    }

    /// <summary>
    /// Adds every public <see cref="IMigration"/> found in the assembly. Each migration must be registered in
    /// dependency injection.
    /// </summary>
    public void AddMigrationsFromAssembly(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        ThrowIfFrozen();

        AddMigration(GetMigrationTypes([assembly]));
    }

    /// <summary>
    /// Adds every public <see cref="IMigration"/> found in the assembly that contains <typeparamref name="T"/>.
    /// </summary>
    public void AddMigrationsFromAssembly<T>() where T : IMigration
    {
        AddMigrationsFromAssembly(typeof(T).Assembly);
    }

    /// <summary>
    /// Adds a migration that is registered in dependency injection.
    /// </summary>
    public void AddMigration<T>() where T : IMigration
    {
        AddMigration(typeof(T));
    }

    /// <summary>
    /// Adds a migration that is registered in dependency injection. Adding a migration type that was already added is ignored.
    /// </summary>
    /// <exception cref="ArgumentException">The type is not registered in dependency injection, is not an <see cref="IMigration"/>, or has the same version as another migration.</exception>
    public void AddMigration(Type migrationType)
    {
        ArgumentNullException.ThrowIfNull(migrationType);
        ThrowIfFrozen();

        TryAddMigration(_migrations, ResolveMigration(migrationType), nameof(migrationType));
    }

    /// <summary>
    /// Adds a migration instance. Adding a migration of a type that was already added is ignored.
    /// </summary>
    /// <exception cref="ArgumentException">The migration has the same version as another migration.</exception>
    public void AddMigration(IMigration migration)
    {
        ArgumentNullException.ThrowIfNull(migration);
        ThrowIfFrozen();

        TryAddMigration(_migrations, migration, nameof(migration));
    }

    public void AddMigration(IEnumerable<Type> migrationTypes)
    {
        ArgumentNullException.ThrowIfNull(migrationTypes);
        ThrowIfFrozen();

        foreach (var migrationType in migrationTypes)
            AddMigration(migrationType);
    }

    /// <summary>
    /// The migrations that will be run, as a read-only collection. The first access freezes the list: if no
    /// migrations were added explicitly, the migrations registered in dependency injection as <see cref="IMigration"/>
    /// are used (see <c>services.AddMigrationsFromAssembly(...)</c>), and adding migrations afterwards throws an
    /// <see cref="InvalidOperationException"/>. Add explicit migrations before first access.
    /// </summary>
    public ICollection<IMigration> Migrations => _frozenMigrations.Value;

    /// <summary>
    /// Runs pending migrations while the migration lock is held. A failed renewal stops the run. The migration list
    /// is frozen on first use, after the lock is acquired, see <see cref="Migrations"/>.
    /// </summary>
    public async Task<MigrationResult> RunMigrationsAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return MigrationResult.Cancelled;

        var handle = await _lockProvider.TryAcquireAsync("migration-manager", _leaseDuration, TimeSpan.Zero).AnyContext();
        if (handle is null)
            return MigrationResult.UnableToAcquireLock;

        var migrationLock = new MigrationLock(handle);
        try
        {
            var options = _migrationStatusRepository.CreateRunOptions();
            var migrationStatus = await GetMigrationStatusAsync(migrationLock, options, cancellationToken).AnyContext();
            foreach (var migrationInfo in migrationStatus.PendingMigrations)
            {
                cancellationToken.ThrowIfCancellationRequested();

                // A started, non-resumable migration requires manual recovery.
                if (migrationInfo.Migration.MigrationType is MigrationType.Versioned && migrationInfo.State is not null && migrationInfo.State.StartedUtc > DateTime.MinValue)
                {
                    _logger.LogError("Migration {Id} failed to complete and cannot be resumed, please correct the error and then delete the migration record to make it run again", migrationInfo.Migration.GetId());
                    return MigrationResult.Failed;
                }

                var result = await RunMigrationAsync(migrationInfo, migrationLock, options, cancellationToken).AnyContext();
                if (result is not MigrationResult.Success)
                    return result;
            }

            cancellationToken.ThrowIfCancellationRequested();
            await migrationLock.RenewAsync(_leaseDuration).AnyContext();
        }
        catch (LockException ex) when (migrationLock.RenewalError is not null)
        {
            _logger.LogError(ex, "Migration lock renewal failed, stopping migrations: {Message}", ex.Message);
            return MigrationResult.Failed;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return MigrationResult.Cancelled;
        }
        catch (Exception ex) when (ex is VersionConflictDocumentException or DuplicateDocumentException)
        {
            _logger.LogError(ex, "Migration state was changed by another writer, stopping migrations: {Message}", ex.Message);
            return MigrationResult.Failed;
        }
        finally
        {
            try
            {
                await handle.ReleaseAsync().AnyContext();
            }
            catch (Exception ex) when (migrationLock.RenewalError is not null)
            {
                _logger.LogWarning(ex, "Failed to release the lost migration lock: {Message}", ex.Message);
            }
        }

        return cancellationToken.IsCancellationRequested ? MigrationResult.Cancelled : MigrationResult.Success;
    }

    private async Task<MigrationResult> RunMigrationAsync(MigrationInfo info, MigrationLock migrationLock, ICommandOptions? options, CancellationToken cancellationToken)
    {
        await migrationLock.RenewAsync(_leaseDuration).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        var state = await MarkMigrationStartedAsync(info, options).AnyContext();

        var logger = _loggerFactory.CreateLogger(info.Migration.GetType());

        async ValueTask RunAttemptAsync(CancellationToken token)
        {
            try
            {
                await migrationLock.RenewAsync(_leaseDuration).AnyContext();
                token.ThrowIfCancellationRequested();
                await info.Migration.RunAsync(new MigrationContext(migrationLock, logger, token)).AnyContext();
                token.ThrowIfCancellationRequested();
            }
            catch (Exception) when (migrationLock.RenewalError is not null)
            {
                // Leave any configured retry policy normally. The failed renewal is checked before saving state.
            }
        }

        Exception? failure = null;
        try
        {
            if (info.Migration.MigrationType is MigrationType.Versioned)
                await RunAttemptAsync(cancellationToken).AnyContext();
            else
                await _resiliencePolicy.ExecuteAsync(RunAttemptAsync, cancellationToken).AnyContext();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return MigrationResult.Cancelled;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed running migration {Id}: {Message}", info.Migration.GetId(), ex.Message);
            failure = ex;
        }

        await migrationLock.RenewAsync(_leaseDuration).AnyContext();
        state.ErrorMessage = failure?.Message;
        state.CompletedUtc = failure is null ? _timeProvider.GetUtcNow().UtcDateTime : null;
        await _migrationStatusRepository.SaveAsync(state, options).AnyContext();
        if (failure is not null)
            return MigrationResult.Failed;

        _logger.LogInformation("Completed migration {Id}", state.Id);
        return MigrationResult.Success;
    }

    private sealed class MigrationLock(ILock handle) : ILock
    {
        private LockException? _renewalError;
        public LockException? RenewalError => Volatile.Read(ref _renewalError);

        public async Task RenewAsync(TimeSpan? timeUntilExpires = null)
        {
            if (RenewalError is { } previous)
                ExceptionDispatchInfo.Throw(previous);

            try
            {
                await handle.RenewAsync(timeUntilExpires).AnyContext();
            }
            catch (LockException ex)
            {
                Interlocked.CompareExchange(ref _renewalError, ex, null);
                throw;
            }
        }

        public string LockId => handle.LockId;
        public string Resource => handle.Resource;
        public DateTime AcquiredTimeUtc => handle.AcquiredTimeUtc;
        public TimeSpan TimeWaitedForLock => handle.TimeWaitedForLock;
        public int RenewalCount => handle.RenewalCount;
        public Task ReleaseAsync() => handle.ReleaseAsync();
        public ValueTask DisposeAsync() => handle.DisposeAsync();
    }

    private Task<MigrationState> MarkMigrationStartedAsync(MigrationInfo info, ICommandOptions? options)
    {
        var state = info.State ?? new MigrationState
        {
            Id = info.Migration.GetId()!,
            MigrationType = info.Migration.MigrationType
        };
        _logger.LogInformation("Starting migration {Id}...", state.Id);
        state.StartedUtc = _timeProvider.GetUtcNow().UtcDateTime;
        state.CompletedUtc = null;
        state.ErrorMessage = null;
        state.Version = info.Migration.Version ?? 0;
        return info.State is null ? _migrationStatusRepository.AddAsync(state, options) : _migrationStatusRepository.SaveAsync(state, options);
    }

    /// <summary>
    /// Gets the pending migrations and current version. The migration list is frozen on first use, see
    /// <see cref="Migrations"/>. If migrations have never run before, the highest migration version is recorded as completed.
    /// </summary>
    public async Task<MigrationStatus> GetMigrationStatus()
    {
        try
        {
            return await GetMigrationStatusAsync(null, null, CancellationToken.None).AnyContext();
        }
        catch (DuplicateDocumentException)
        {
            // A concurrent caller created the baseline. Read its persisted state.
            return await GetMigrationStatusAsync(null, null, CancellationToken.None).AnyContext();
        }
    }

    private async Task<MigrationStatus> GetMigrationStatusAsync(MigrationLock? migrationLock, ICommandOptions? options, CancellationToken cancellationToken)
    {
        EnsureMigrationsDiscovered();
        var migrations = _migrations.OrderBy(m => m.Version).ToList();
        string[] migrationIds = migrations.Select(m => m.GetId()!).ToArray();

        // get by id to ensure latest document versions
        var migrationStatesByIds = await _migrationStatusRepository.GetByIdsAsync(migrationIds, options).AnyContext();
        var migrationStates = migrationStatesByIds.ToList();

        // get all to add any additional migrations that are not configured
        var otherMigrationStates = await _migrationStatusRepository.GetAllAsync(o => o.PageLimit(1000)).AnyContext();
        migrationStates.AddRange(otherMigrationStates.Documents.Where(m => !migrationStates.Any(s => String.Equals(s.Id, m.Id, StringComparison.Ordinal))));

        var migrationInfos = migrations.Select(m => new MigrationInfo
        {
            Migration = m,
            State = migrationStates.FirstOrDefault(s => String.Equals(s.Id, m.GetId(), StringComparison.Ordinal))
        }).ToList();

        var versioned = migrationInfos.Where(i => i.Migration.MigrationType != MigrationType.Repeatable && i.Migration.Version.HasValue).ToArray();

        // On a fresh store, baseline versioned migrations and leave repeatables pending.
        if (migrationStates.Count is 0 && versioned.Length > 0)
        {
            if (migrationLock is not null)
                await migrationLock.RenewAsync(_leaseDuration).AnyContext();
            cancellationToken.ThrowIfCancellationRequested();

            int max = versioned.Max(v => v.Migration.Version!.Value);
            var now = _timeProvider.GetUtcNow().UtcDateTime;
            var baseline = await _migrationStatusRepository.AddAsync(new MigrationState
            {
                Id = max.ToString(),
                Version = max,
                MigrationType = MigrationType.Versioned,
                StartedUtc = now,
                CompletedUtc = now
            }, options).AnyContext();
            migrationStates.Add(baseline);
        }

        int currentVersion = migrationStates.Where(m => m.MigrationType != MigrationType.Repeatable && m.CompletedUtc.HasValue)
            .Select(m => m.Version).DefaultIfEmpty(-1).Max();

        var pendingMigrations = new List<MigrationInfo>();
        pendingMigrations.AddRange(versioned.Where(m => m.Migration.Version!.Value > currentVersion).OrderBy(m => m.Migration.Version!.Value));

        // An interrupted repeatable migration remains pending for the same revision.
        pendingMigrations.AddRange(migrationInfos.Where(i => i.Migration.MigrationType is MigrationType.Repeatable &&
            (i.State is null || i.State.Version < i.Migration.Version ||
             (i.State.Version == (i.Migration.Version ?? 0) && (i.State.CompletedUtc is null || i.State.ErrorMessage is not null)))));

        return new MigrationStatus(pendingMigrations, currentVersion);
    }

    internal void EnsureMigrationsDiscovered()
    {
        _ = _frozenMigrations.Value;
    }

    private void ThrowIfFrozen()
    {
        if (_frozenMigrations.IsValueCreated)
            throw new InvalidOperationException("Can't add migrations after the list has been frozen.");
    }

    private ICollection<IMigration> DiscoverMigrations()
    {
        LogAssemblyLoadFailures();

        if (_migrations.Count is not 0)
            return _migrations.AsReadOnly();

        var discovered = new List<IMigration>();
        foreach (var migration in _serviceProvider.GetServices<IMigration>())
            TryAddMigration(discovered, migration, nameof(migration));

        if (discovered.Count is 0)
        {
            _logger.LogWarning("No migrations are registered in dependency injection, scanning all loaded assemblies for migrations. Call services.AddMigrationsFromAssembly(...) to register migrations explicitly");
            foreach (var migrationType in GetMigrationTypes(GetLoadedAssemblies()))
                TryAddMigration(discovered, ResolveMigration(migrationType), nameof(migrationType));
        }

        if (discovered.Count is 0)
            _logger.LogWarning("No migrations were found. Migrations must be public, non-abstract classes that implement {MigrationInterface} and are registered in dependency injection", nameof(IMigration));

        _migrations.AddRange(discovered);
        return _migrations.AsReadOnly();
    }

    internal virtual IEnumerable<Assembly> GetLoadedAssemblies()
    {
        return AppDomain.CurrentDomain.GetAssemblies().Where(a => !a.IsDynamic);
    }

    private void LogAssemblyLoadFailures()
    {
        foreach (var failure in _serviceProvider.GetServices<MigrationAssemblyLoadFailure>())
            _logger.LogWarning("Unable to load all types from assembly {Assembly}, migrations in types that failed to load will not run: {LoaderMessages}", failure.AssemblyName, failure.LoaderMessages);
    }

    private IMigration ResolveMigration(Type migrationType)
    {
        object? migrationInstance = _serviceProvider.GetService(migrationType);
        if (migrationInstance is null)
            throw new ArgumentException($"Unable to get instance of type '{migrationType.Name}'. Please ensure it's registered in Dependency Injection.", nameof(migrationType));

        if (migrationInstance is not IMigration migration)
            throw new ArgumentException($"Type '{migrationType.Name}' must implement interface '{nameof(IMigration)}'.", nameof(migrationType));

        return migration;
    }

    private void TryAddMigration(List<IMigration> migrations, IMigration migration, string parameterName)
    {
        var migrationType = migration.GetType();
        if (migrations.Any(m => m.GetType() == migrationType))
        {
            _logger.LogDebug("Migration {MigrationType} was already added, ignoring", migrationType.Name);
            return;
        }

        var versionedMigrations = migrations.Where(m => m.MigrationType is not MigrationType.Repeatable && m.Version.HasValue);
        if (migration.Version.HasValue && versionedMigrations.Any(m => m.Version is { } v && v == migration.Version))
            throw new ArgumentException($"Duplicate migration version detected for '{migrationType.Name}'", parameterName);

        migrations.Add(migration);
    }

    private IEnumerable<Type> GetMigrationTypes(IEnumerable<Assembly> assemblies)
    {
        var migrationTypes = new List<Type>();
        foreach (var assembly in assemblies)
        {
            var scanResult = MigrationTypeScanner.Scan(assembly);
            if (scanResult.LoaderMessages is not null)
                _logger.LogDebug("Unable to load all types from assembly {Assembly} while searching for migrations: {LoaderMessages}", assembly.FullName, scanResult.LoaderMessages);

            migrationTypes.AddRange(scanResult.Types);
        }

        return migrationTypes;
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
    public bool NeedsMigration => PendingMigrations.Count > 0;
    public bool RequiresOffline => PendingMigrations.Any(m => m.Migration.RequiresOffline);
}
