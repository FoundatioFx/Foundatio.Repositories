using System;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Lock;
using Foundatio.Repositories.Extensions;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Migrations;

/// <summary>
/// The lock held while migrations run. It counts as lost only when another runner may have taken over: an unreachable
/// cache is tolerated until the lock is about to expire, and an expired lock is taken again if no other runner started the
/// current migration.
/// </summary>
internal sealed class MigrationLock : ILock
{
    private const string LockName = "migration-manager";
    private static readonly TimeSpan _duration = TimeSpan.FromMinutes(30);
    private static readonly TimeSpan _renewalInterval = TimeSpan.FromMinutes(1);

    private readonly ILockProvider _lockProvider;
    private readonly IMigrationStateRepository _stateRepository;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly AsyncLock _renewLock = new();
    private readonly CancellationTokenSource _lost = new();
    private ILock _lock;
    private DateTimeOffset _expiresUtc;

    private MigrationLock(ILock acquiredLock, DateTimeOffset expiresUtc, ILockProvider lockProvider, IMigrationStateRepository stateRepository, TimeProvider timeProvider, ILogger logger)
    {
        _lock = acquiredLock;
        _expiresUtc = expiresUtc;
        _lockProvider = lockProvider;
        _stateRepository = stateRepository;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public static async Task<MigrationLock?> TryAcquireAsync(ILockProvider lockProvider, IMigrationStateRepository stateRepository, TimeProvider timeProvider, ILogger logger)
    {
        var expiresUtc = timeProvider.GetUtcNow().Add(_duration);
        var acquiredLock = await lockProvider.TryAcquireAsync(LockName, _duration, TimeSpan.Zero).AnyContext();
        return acquiredLock is null ? null : new MigrationLock(acquiredLock, expiresUtc, lockProvider, stateRepository, timeProvider, logger);
    }

    /// <summary>
    /// The migration that is about to run or running. Its stored state shows whether another runner took over.
    /// </summary>
    public MigrationInfo? CurrentMigration { get; set; }

    /// <summary>
    /// Cancelled once the lock is lost or released. After that it can't be renewed.
    /// </summary>
    public CancellationToken LostToken => _lost.Token;

    public string LockId => _lock.LockId;
    public string Resource => _lock.Resource;
    public DateTime AcquiredTimeUtc => _lock.AcquiredTimeUtc;
    public TimeSpan TimeWaitedForLock => _lock.TimeWaitedForLock;
    public int RenewalCount => _lock.RenewalCount;

    /// <summary>
    /// Runs the action and renews the lock in the background until it ends.
    /// </summary>
    public async Task RunWithRenewalAsync(Func<Task> action)
    {
        var timer = new PeriodicTimer(_renewalInterval, _timeProvider);
        var renewal = RenewPeriodicallyAsync(timer);

        try
        {
            await action().AnyContext();
        }
        finally
        {
            timer.Dispose();
            await renewal.AnyContext();
        }
    }

    private async Task RenewPeriodicallyAsync(PeriodicTimer timer)
    {
        try
        {
            while (await timer.WaitForNextTickAsync().AnyContext())
                await RenewAsync().AnyContext();
        }
        catch (LockException)
        {
            // RenewAsync logged it and cancelled LostToken, which stops the migration
        }
    }

    /// <remarks>
    /// Always renews for the full duration, because the next background renewal would replace a requested one anyway.
    /// </remarks>
    public async Task RenewAsync(TimeSpan? timeUntilExpires = null)
    {
        try
        {
            using (await _renewLock.LockAsync().AnyContext())
                await RenewOrRetakeAsync().AnyContext();
        }
        catch
        {
            await _lost.CancelAsync().AnyContext();
            throw;
        }
    }

    private async Task RenewOrRetakeAsync()
    {
        if (_lost.IsCancellationRequested)
            throw new LockException("The migration lock is no longer held.");

        var renewedUtc = _timeProvider.GetUtcNow();
        try
        {
            await _lock.RenewAsync(_duration).AnyContext();
            _expiresUtc = renewedUtc.Add(_duration);
        }
        catch (Exception ex) when (!IsRejected(ex) && OutlastsNextRenewal())
        {
            _logger.LogWarning(ex, "Unable to renew the migration lock, it expires at {ExpiresUtc}: {Message}", _expiresUtc, ex.Message);
        }
        catch (Exception ex)
        {
            if (await TryRetakeAsync().AnyContext())
                return;

            _logger.LogError(ex, "Lost the migration lock, stopping at migration {Id}: {Message}", CurrentMigration?.Migration.GetId(), ex.Message);
            throw new LockException("The migration lock was lost.", ex);
        }
    }

    /// <summary>
    /// The provider rejected the renewal because the lock isn't ours. An inner exception means it couldn't reach the cache.
    /// </summary>
    private static bool IsRejected(Exception ex)
    {
        return ex is LockException { InnerException: null };
    }

    private bool OutlastsNextRenewal()
    {
        return _timeProvider.GetUtcNow().Add(_renewalInterval) < _expiresUtc;
    }

    private async Task<bool> TryRetakeAsync()
    {
        var acquiredUtc = _timeProvider.GetUtcNow();
        var newLock = await _lockProvider.TryAcquireAsync(LockName, _duration, TimeSpan.Zero).AnyContext();
        if (newLock is null)
            return false;

        if (await HasAnotherRunnerTakenOverAsync().AnyContext())
        {
            await newLock.DisposeAsync().AnyContext();
            return false;
        }

        _logger.LogWarning("The migration lock expired and was taken again");
        _lock = newLock;
        _expiresUtc = acquiredUtc.Add(_duration);
        return true;
    }

    private async Task<bool> HasAnotherRunnerTakenOverAsync()
    {
        if (CurrentMigration?.Migration.GetId() is not { } id)
            return true;

        try
        {
            var storedState = await _stateRepository.GetByIdAsync(id).AnyContext();
            return storedState?.StartedUtc != CurrentMigration.State?.StartedUtc;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unable to check whether another runner started migration {Id}: {Message}", id, ex.Message);
            return true;
        }
    }

    public Task ReleaseAsync()
    {
        return DisposeAsync().AsTask();
    }

    public async ValueTask DisposeAsync()
    {
        await _lost.CancelAsync().AnyContext();
        using (await _renewLock.LockAsync().AnyContext())
            await _lock.DisposeAsync().AnyContext();
    }
}
