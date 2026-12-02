using System;
using System.Collections.Generic;
using System.IO.Hashing;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Serialization;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Lock;
using Foundatio.Messaging;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Queues;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Serialization;
using Foundatio.Resilience;
using Foundatio.Serializer;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

public class ElasticConfiguration : IElasticConfigurationCompatibility
{
    protected readonly IQueue<WorkItemData>? _workItemQueue;
    protected readonly ILogger _logger;
    protected readonly ILockProvider _beginReindexLockProvider;
    protected readonly ILockProvider _lockProvider;
    private readonly List<IIndex> _indexes = new();
    private readonly Lazy<IReadOnlyCollection<IIndex>> _frozenIndexes;
    private readonly Lazy<ElasticsearchClient> _client;
    private readonly Lazy<ICustomFieldDefinitionRepository?> _customFieldDefinitionRepository;
    protected readonly bool _shouldDisposeCache;
    private readonly bool _shouldDisposeMessageBus;
    private readonly ICacheClient _configureIndexesCache;
    public const string ConfigureIndexesResourceName = "configure-indexes";
    private int _disposed;

    /// <summary>Retains the original constructor signature for already-compiled consumers.</summary>
    public ElasticConfiguration(IQueue<WorkItemData>? workItemQueue, ICacheClient? cacheClient, IMessageBus? messageBus, ITextSerializer? serializer, TimeProvider? timeProvider, IResiliencePolicyProvider? resiliencePolicyProvider, ILoggerFactory? loggerFactory)
        : this(workItemQueue, cacheClient, messageBus, serializer, timeProvider, resiliencePolicyProvider, loggerFactory, null)
    {
    }

    public ElasticConfiguration(IQueue<WorkItemData>? workItemQueue = null, ICacheClient? cacheClient = null, IMessageBus? messageBus = null, ITextSerializer? serializer = null, TimeProvider? timeProvider = null, IResiliencePolicyProvider? resiliencePolicyProvider = null, ILoggerFactory? loggerFactory = null, ILockProvider? lockProvider = null)
    {
        _workItemQueue = workItemQueue;
        TimeProvider = timeProvider ?? TimeProvider.System;
        LoggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = LoggerFactory.CreateLogger(GetType());

        if (serializer is null)
        {
            _logger.LogWarning("No serializer configured, using default System.Text.Json serializer");
            serializer = new Foundatio.Serializer.SystemTextJsonSerializer(
                new System.Text.Json.JsonSerializerOptions().ConfigureFoundatioRepositoryDefaults());
        }

        Serializer = serializer;
        ResiliencePolicyProvider = resiliencePolicyProvider ?? cacheClient?.GetResiliencePolicyProvider() ?? new ResiliencePolicyProvider();
        ResiliencePolicy = ResiliencePolicyProvider.GetPolicy<ElasticConfiguration>(_logger, TimeProvider);
        Cache = cacheClient ?? new InMemoryCacheClient(new InMemoryCacheClientOptions { CloneValues = true, ResiliencePolicyProvider = ResiliencePolicyProvider, TimeProvider = TimeProvider, LoggerFactory = LoggerFactory });
        _shouldDisposeCache = cacheClient is null;
        _configureIndexesCache = new ScopedCacheClient(Cache, ConfigureIndexesResourceName);
        _shouldDisposeMessageBus = messageBus is null;
        messageBus ??= new InMemoryMessageBus(new InMemoryMessageBusOptions { ResiliencePolicyProvider = ResiliencePolicyProvider, TimeProvider = TimeProvider, LoggerFactory = LoggerFactory });
        MessageBus = messageBus;
        _lockProvider = lockProvider ?? new CacheLockProvider(Cache, messageBus, TimeProvider, ResiliencePolicyProvider, LoggerFactory);
        _beginReindexLockProvider = new ThrottlingLockProvider(Cache, 1, TimeSpan.FromMinutes(15), TimeProvider, ResiliencePolicyProvider, LoggerFactory);

        // Reindex serialization is only as distributed as the cache behind the lock provider. With the
        // in-memory default, two processes each believe they hold the reindex lock and can both copy and flip
        // the same alias, so warn rather than let a single-process guarantee pass for a distributed one.
        if (lockProvider is null && cacheClient is null)
            _logger.LogWarning("No cache client or lock provider configured, so index locks only serialize within this process. Configure a distributed cache (e.g. Redis) before running more than one instance, or index migrations can overlap.");
        _frozenIndexes = new Lazy<IReadOnlyCollection<IIndex>>(() => _indexes.AsReadOnly());
        _customFieldDefinitionRepository = new Lazy<ICustomFieldDefinitionRepository?>(CreateCustomFieldDefinitionRepository);
        _client = new Lazy<ElasticsearchClient>(CreateElasticClient);
    }

    protected virtual ElasticsearchClient CreateElasticClient()
    {
        var settings = new ElasticsearchClientSettings(
            CreateConnectionPool() ?? new SingleNodePool(new Uri("http://localhost:9200")),
            sourceSerializer: (_, clientSettings) =>
                new DefaultSourceSerializer(clientSettings, options => options.ConfigureFoundatioRepositoryDefaults()));
        ConfigureSettings(settings);
        foreach (var index in Indexes)
            index.ConfigureSettings(settings);

        return new ElasticsearchClient(settings);
    }

    public virtual void ConfigureGlobalQueryBuilders(ElasticQueryBuilder builder) { }

    public virtual void ConfigureGlobalQueryParsers(ElasticQueryParserConfiguration config) { }

    protected virtual void ConfigureSettings(ElasticsearchClientSettings settings)
    {
        settings.EnableTcpKeepAlive(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(2));
    }

    protected virtual NodePool? CreateConnectionPool()
    {
        return null;
    }

    public ElasticsearchClient Client => _client.Value;
    public ICacheClient Cache { get; }
    public IMessageBus MessageBus { get; }
    public ITextSerializer Serializer { get; }
    public ILockProvider LockProvider => _lockProvider;
    public ILoggerFactory LoggerFactory { get; }
    public IResiliencePolicyProvider ResiliencePolicyProvider { get; }
    public IResiliencePolicy ResiliencePolicy { get; }
    public TimeProvider TimeProvider { get; set; }
    public IReadOnlyCollection<IIndex> Indexes => _frozenIndexes.Value;
    public ICustomFieldDefinitionRepository? CustomFieldDefinitionRepository => _customFieldDefinitionRepository.Value;

    private CustomFieldDefinitionIndex? _customFieldDefinitionIndex = null;
    private ICustomFieldDefinitionRepository? CreateCustomFieldDefinitionRepository()
    {
        if (_customFieldDefinitionIndex == null)
            return null;

        return new CustomFieldDefinitionRepository(_customFieldDefinitionIndex, _lockProvider);
    }

    public CustomFieldDefinitionIndex AddCustomFieldIndex(string name = "customfield", int replicas = 1)
    {
        _customFieldDefinitionIndex = new CustomFieldDefinitionIndex(this, name, replicas);
        AddIndex(_customFieldDefinitionIndex);
        return _customFieldDefinitionIndex;
    }

    public void AddIndex(IIndex index)
    {
        if (_frozenIndexes.IsValueCreated)
            throw new InvalidOperationException("Can't add indexes after the list has been frozen.");

        if (_indexes.Any(i => String.Equals(i.Name, index.Name, StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException($"An index with name '{index.Name}' has already been registered.", nameof(index));

        _indexes.Add(index);
    }

    public IIndex? GetIndex(string name)
    {
        foreach (var index in Indexes)
            if (index.Name.Equals(name, StringComparison.OrdinalIgnoreCase))
                return index;

        return null;
    }

    public async Task ConfigureIndexesAsync(IEnumerable<IIndex>? indexes = null, bool beginReindexingOutdated = true)
    {
        if (indexes is not null)
        {
            var indexList = indexes as ICollection<IIndex> ?? indexes.ToArray();
            _logger.LogInformation("Configuring {IndexCount} explicit indexes (beginReindexingOutdated={BeginReindexingOutdated})", indexList.Count, beginReindexingOutdated);
            await Task.WhenAll(indexList.Select(idx => ConfigureIndexInternalAsync(idx, beginReindexingOutdated))).AnyContext();
            return;
        }

        string cacheKey = GetConfigureIndexesCacheKey();

        if (await TryCheckCacheMarkerAsync(cacheKey).AnyContext())
        {
            _logger.LogInformation("Skipping index configuration, already configured recently");
            return;
        }

        await using var configLock = await _lockProvider.AcquireAsync(
            ConfigureIndexesResourceName, TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(1)).AnyContext();

        if (configLock is null)
        {
            _logger.LogInformation("Skipping index configuration, another process is currently configuring");
            return;
        }

        if (await TryCheckCacheMarkerAsync(cacheKey).AnyContext())
        {
            _logger.LogInformation("Skipping index configuration, configured by another process while waiting for lock");
            return;
        }

        _logger.LogInformation("Configuring {IndexCount} indexes (beginReindexingOutdated={BeginReindexingOutdated})...", Indexes.Count, beginReindexingOutdated);

        await Task.WhenAll(Indexes.Select(idx => ConfigureIndexInternalAsync(idx, beginReindexingOutdated))).AnyContext();

        await TrySetCacheMarkerAsync(cacheKey).AnyContext();
    }

    private async Task ConfigureIndexInternalAsync(IIndex idx, bool beginReindexingOutdated)
    {
        await idx.ConfigureAsync().AnyContext();
        await idx.MaintainAsync(includeOptionalTasks: false).AnyContext();

        if (!beginReindexingOutdated)
            return;

        if (idx is not IVersionedIndex versionedIndex)
            return;

        int currentVersion = await versionedIndex.GetCurrentVersionAsync().AnyContext();
        if (versionedIndex.Version <= currentVersion)
            return;

        if (_workItemQueue == null || _beginReindexLockProvider == null)
            throw new InvalidOperationException("Must specify work item queue and lock provider in order to migrate index versions.");

        var reindexWorkItem = versionedIndex.CreateReindexWorkItem(currentVersion);
        bool isReindexing = await _lockProvider.IsLockedAsync(ElasticReindexer.GetLockName(versionedIndex.Name)).AnyContext();
        if (isReindexing)
            return;

        // enqueue reindex to new version, only allowed every 15 minutes
        string enqueueReindexLockName = String.Join(":", "enqueue-reindex", reindexWorkItem.Alias, reindexWorkItem.OldIndex, reindexWorkItem.NewIndex);
        await _beginReindexLockProvider.TryUsingAsync(enqueueReindexLockName, async () => { await _workItemQueue.EnqueueAsync(reindexWorkItem).AnyContext(); }, TimeSpan.Zero, new CancellationToken(true)).AnyContext();
    }

    public Task MaintainIndexesAsync(IEnumerable<IIndex>? indexes = null)
    {
        if (indexes is null)
            indexes = Indexes;

        var tasks = new List<Task>();
        foreach (var idx in indexes)
            tasks.Add(idx.MaintainAsync());

        return Task.WhenAll(tasks);
    }

    public async Task DeleteIndexesAsync(IEnumerable<IIndex>? indexes = null)
    {
        if (indexes is null)
            indexes = Indexes;

        var tasks = new List<Task>();
        foreach (var idx in indexes)
            tasks.Add(idx.DeleteAsync());

        try
        {
            await Task.WhenAll(tasks).AnyContext();
        }
        finally
        {
            await TryRemoveCacheMarkerAsync().AnyContext();
        }
    }

    /// <summary>Retains the original CLR signature for already-compiled consumers.</summary>
    public Task ReindexAsync(IEnumerable<IIndex>? indexes, Func<int, string?, Task>? progressCallbackAsync)
        => ReindexAsync(indexes, progressCallbackAsync, CancellationToken.None);

    /// <summary>Reindexes outdated indexes, stopping before further work when the caller cancels.</summary>
    public async Task ReindexAsync(IEnumerable<IIndex>? indexes = null, Func<int, string?, Task>? progressCallbackAsync = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (indexes is null)
            indexes = Indexes;

        var outdatedIndexes = new List<IVersionedIndex>();
        foreach (var versionedIndex in indexes.OfType<IVersionedIndex>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            int currentVersion = await versionedIndex.GetCurrentVersionAsync().AnyContext();
            cancellationToken.ThrowIfCancellationRequested();
            if (versionedIndex.Version <= currentVersion)
                continue;

            outdatedIndexes.Add(versionedIndex);
        }

        if (outdatedIndexes.Count == 0)
            return;

        List<Exception>? failures = null;
        try
        {
            foreach (var outdatedIndex in outdatedIndexes)
            {
                // Whole-migration replay is unsafe after an ambiguous cutover, regardless of exception type.
                // Recovery must inspect durable completion and task/block state, not merely the index version.
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await outdatedIndex.ReindexAsync((progress, message) =>
                            progressCallbackAsync?.Invoke(progress / outdatedIndexes.Count, message) ?? Task.CompletedTask, cancellationToken)
                        .AnyContext();
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Reindex of {IndexName} did not complete; automatic replay was not attempted", outdatedIndex.Name);
                    (failures ??= []).Add(ex);
                }
            }

            if (failures is { Count: > 0 })
                throw new AggregateException($"{failures.Count} of {outdatedIndexes.Count} index(es) failed to reindex.", failures);
        }
        finally
        {
            // A cancelled migration may already have changed aliases. Do not let the recent-configuration
            // marker suppress the next configuration/recovery attempt. Cleanup does not inherit cancellation.
            await TryRemoveCacheMarkerAsync().AnyContext();
        }
    }

    /// <inheritdoc />
    public async Task UpgradeIndexCompatibilityAsync(IEnumerable<IIndex>? indexes = null, Func<int, string?, Task>? progressCallbackAsync = null, CancellationToken cancellationToken = default)
    {
        IIndex[] configuredIndexes = (indexes ?? Indexes).ToArray();
        var ownedIndexes = configuredIndexes.Select(RequireRegisteredCompatibilityIndex).ToArray();
        var upgrader = new ElasticIndexCompatibilityUpgrader(Client, TimeProvider, _logger, _lockProvider);
        var plans = new List<(Index Index, IndexCompatibilityInfo[] Candidates)>(configuredIndexes.Length);

        // Validate every caller-supplied index and compatibility state before the first write block or destination
        // creation. A bad item later in the sequence must never leave an earlier index partially upgraded.
        foreach (var index in ownedIndexes)
        {
            await ThrowIfSchemaUpgradePendingAsync(index, cancellationToken).AnyContext();
            var compatibility = await index.GetIndexCompatibilityAsync(cancellationToken).AnyContext();
            ThrowIfUnsupportedCompatibility(compatibility, index.Name);
            var candidates = GetCompatibilityUpgradeCandidates(index, compatibility);
            if (candidates.Length is 0)
                continue;

            await ReindexSafetyState.EnsureNoPendingPromotionAsync(Client, index.Name, cancellationToken).AnyContext();
            plans.Add((index, candidates));
        }

        var duplicateSources = plans
            .SelectMany(plan => plan.Candidates.Select(candidate => new
            {
                Index = plan.Index.Name,
                Source = candidate.Name
            }))
            .GroupBy(item => item.Source, StringComparer.Ordinal)
            .Where(group => group.Skip(1).Any())
            .Select(group => $"{group.Key} <= {String.Join(", ", group.Select(item => item.Index))}")
            .ToArray();
        if (duplicateSources.Length > 0)
            throw new RepositoryException($"Multiple configured indexes claim the same compatibility source: {String.Join("; ", duplicateSources)}.");

        var duplicateTargets = plans
            .SelectMany(plan => plan.Candidates.Select(candidate => new
            {
                Source = candidate.Name,
                Target = CompatibilityIndexName.Create(candidate.Name, candidate.ServerMajor, plan.Index.Name)
            }))
            .GroupBy(item => item.Target, StringComparer.Ordinal)
            .Where(group => group.Skip(1).Any())
            .Select(group => $"{group.Key} <= {String.Join(", ", group.Select(item => item.Source))}")
            .ToArray();
        if (duplicateTargets.Length > 0)
            throw new RepositoryException($"Multiple compatibility sources in the requested batch resolve to the same destination: {String.Join("; ", duplicateTargets)}.");

        foreach (var (index, candidates) in plans)
        {
            foreach (var candidate in candidates)
                await upgrader.ValidateAsync(index, candidate, cancellationToken).AnyContext();
        }

        foreach (var (index, _) in plans)
        {
            string lockKey = ElasticReindexer.GetLockName(index.Name);
            using var acquisitionCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            acquisitionCancellation.CancelAfter(TimeSpan.FromMinutes(1));
            await using var reindexLock = await _lockProvider.AcquireAsync(
                lockKey,
                TimeSpan.FromMinutes(20),
                acquisitionCancellation.Token).AnyContext();

            await ThrowIfSchemaUpgradePendingAsync(index, cancellationToken).AnyContext();
            var compatibility = await index.GetIndexCompatibilityAsync(cancellationToken).AnyContext();
            ThrowIfUnsupportedCompatibility(compatibility, index.Name);
            var candidates = GetCompatibilityUpgradeCandidates(index, compatibility);
            if (candidates.Length is 0)
                continue;

            await ReindexSafetyState.EnsureNoPendingPromotionAsync(Client, index.Name, cancellationToken).AnyContext();
            foreach (var candidate in candidates)
            {
                await reindexLock.RenewAsync().AnyContext();
                await upgrader.ValidateAsync(index, candidate, cancellationToken).AnyContext();
            }

            foreach (var candidate in candidates)
            {
                await upgrader.UpgradeAsync(index, candidate, reindexLock, async (progress, message) =>
                {
                    if (progressCallbackAsync is not null)
                        await progressCallbackAsync(progress, message).AnyContext();
                }, cancellationToken).AnyContext();
            }

            var remaining = await index.GetIndexCompatibilityAsync(cancellationToken).AnyContext();
            EnsureCompatibilityUpgradeComplete(remaining, index.Name);
        }
    }

    internal static void EnsureCompatibilityUpgradeComplete(IReadOnlyCollection<IndexCompatibilityInfo> remaining, string indexName)
    {
        ThrowIfUnsupportedCompatibility(remaining, indexName);
        var incompatible = remaining.Where(i => i.State is not IndexCompatibilityState.Current).Select(i => i.Name).ToArray();
        if (incompatible.Length > 0)
            throw new RepositoryException($"Elasticsearch version compatibility upgrade for index '{indexName}' did not complete. Remaining incompatible indexes: {String.Join(", ", incompatible)}.");
    }

    private static async Task ThrowIfSchemaUpgradePendingAsync(Index index, CancellationToken cancellationToken)
    {
        if (index is not IVersionedIndex versionedIndex)
            return;

        cancellationToken.ThrowIfCancellationRequested();
        int currentVersion = await versionedIndex.GetCurrentVersionAsync().AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        if (currentVersion >= 0 && currentVersion != versionedIndex.Version)
        {
            throw new RepositoryException(
                $"Index '{index.Name}' currently uses schema version {currentVersion}, but version {versionedIndex.Version} is configured. Complete the schema reindex before upgrading Elasticsearch index compatibility.");
        }
    }

    private static IndexCompatibilityInfo[] GetCompatibilityUpgradeCandidates(
        Index index,
        IReadOnlyCollection<IndexCompatibilityInfo> compatibility)
    {
        var candidates = compatibility
            .Where(i => i.RequiresReindexBeforeNextMajorUpgrade)
            .OrderBy(i => CompatibilityIndexName.GetCanonicalName(i.Name, index.Name), StringComparer.Ordinal)
            .ToArray();

        // Registration reserves names even when an index is absent or outside the requested batch. This check
        // also runs for refreshed candidates under the lock, before either source or destination is mutated.
        foreach (var candidate in candidates)
        {
            string target = CompatibilityIndexName.Create(candidate.Name, candidate.ServerMajor, index.Name);
            foreach (var registered in index.Configuration.Indexes)
            {
                if (ReferenceEquals(registered, index) || !IsCompatibilityDestinationReserved(registered, target))
                    continue;

                throw new RepositoryException(
                    $"Compatibility destination '{target}' for source '{candidate.Name}' is reserved by registered index '{registered.Name}'. Use non-conflicting index names before retrying.");
            }
        }

        var conflictingTargets = candidates
            .GroupBy(candidate => CompatibilityIndexName.Create(candidate.Name, candidate.ServerMajor, index.Name), StringComparer.Ordinal)
            .Where(group => group.Skip(1).Any())
            .Select(group => $"{group.Key} <= {String.Join(", ", group.Select(candidate => candidate.Name))}")
            .ToArray();
        if (conflictingTargets.Length > 0)
        {
            throw new RepositoryException(
                $"Multiple compatibility source indexes for '{index.Name}' resolve to the same destination: {String.Join("; ", conflictingTargets)}.");
        }

        return candidates;
    }

    private static bool IsCompatibilityDestinationReserved(IIndex registered, string target)
    {
        if (String.Equals(registered.Name, target, StringComparison.Ordinal))
            return true;

        // Reservation is conservative: any native claim is a conflict, even when multiple registrations
        // claim the same name. Source-discovery arbitration would incorrectly let those claims cancel out.
        if (registered is Index index)
        {
            ReadOnlySpan<char> name = target;
            const string errorSuffix = "-error";
            if (index.IsNativeIndexName(name)
                || (name.EndsWith(errorSuffix, StringComparison.Ordinal)
                    && index.IsNativeIndexName(name[..^errorSuffix.Length])))
            {
                return true;
            }
        }

        if (registered is not DailyIndex dailyIndex)
            return false;

        if (dailyIndex.Aliases.Any(alias => String.Equals(alias.Name, target, StringComparison.Ordinal)))
            return true;

        // Dated aliases omit the schema-version segment. Validate their suffix with the virtual native-name
        // hook so monthly and custom date formats are honored without reserving every similarly prefixed name.
        ReadOnlySpan<char> suffix = target.AsSpan();
        if (!suffix.StartsWith(dailyIndex.Name.AsSpan(), StringComparison.Ordinal))
            return false;

        suffix = suffix[dailyIndex.Name.Length..];
        return suffix.StartsWith("-", StringComparison.Ordinal)
            && dailyIndex.IsNativeIndexName(String.Concat(dailyIndex.VersionedName.AsSpan(), suffix));
    }

    /// <inheritdoc />
    public async Task<IndexCompatibilityUpgradeStatus> InspectIndexCompatibilityUpgradeAsync(
        IIndex index,
        string sourceIndex,
        CancellationToken cancellationToken = default)
    {
        ValidateCompatibilityRecoverySource(index, sourceIndex);
        var compatibilityIndex = RequireRegisteredCompatibilityIndex(index);
        var recovery = new ElasticIndexCompatibilityRecovery(Client, _lockProvider, _logger);
        return await recovery.InspectAsync(compatibilityIndex, sourceIndex, cancellationToken).AnyContext();
    }

    /// <inheritdoc />
    public async Task<IndexCompatibilityUpgradeStatus> RecoverIndexCompatibilityUpgradeAsync(
        IIndex index,
        string sourceIndex,
        CancellationToken cancellationToken = default)
    {
        ValidateCompatibilityRecoverySource(index, sourceIndex);
        var compatibilityIndex = RequireRegisteredCompatibilityIndex(index);
        var recovery = new ElasticIndexCompatibilityRecovery(Client, _lockProvider, _logger);
        return await recovery.RecoverAsync(compatibilityIndex, sourceIndex, cancellationToken).AnyContext();
    }

    private static void ValidateCompatibilityRecoverySource(IIndex index, string sourceIndex)
    {
        ArgumentNullException.ThrowIfNull(index);
        ElasticIndexCompatibilityRecovery.ValidateExactIndexName(sourceIndex);
        if (index is Index compatibilityIndex && !compatibilityIndex.IsPotentialCompatibilitySourceName(sourceIndex))
            throw new ArgumentException($"Compatibility recovery source '{sourceIndex}' does not belong to configured index '{index.Name}'.", nameof(sourceIndex));
    }

    private Index RequireRegisteredCompatibilityIndex(IIndex index)
    {
        ArgumentNullException.ThrowIfNull(index);
        if (index is not Index compatibilityIndex)
            throw new NotSupportedException($"Index '{index.Name}' is implemented by '{index.GetType().FullName}' and cannot be managed by the Foundatio Elasticsearch compatibility workflow.");

        if (!ReferenceEquals(index.Configuration, this))
            throw new ArgumentException($"Index '{index.Name}' belongs to a different Elasticsearch configuration.", nameof(index));

        if (!Indexes.Any(registered => ReferenceEquals(registered, index)))
            throw new ArgumentException($"Index '{index.Name}' is not registered with this Elasticsearch configuration.", nameof(index));

        return compatibilityIndex;
    }

    private static void ThrowIfUnsupportedCompatibility(IReadOnlyCollection<IndexCompatibilityInfo> compatibility, string indexName)
    {
        var unsupported = compatibility.Where(i => i.State is IndexCompatibilityState.Unsupported).ToArray();
        if (unsupported.Length is 0)
            return;

        string details = String.Join(", ", unsupported.Select(i => $"{i.Name} (created by Elasticsearch {i.CreatedMajor}, server {i.ServerMajor})"));
        throw new RepositoryException($"Index '{indexName}' contains physical indexes that skipped an Elasticsearch major-version reindex and cannot be upgraded automatically: {details}. Restore a supported snapshot and upgrade one major at a time.");
    }

    private string GetConfigureIndexesCacheKey()
    {
        var hasher = new XxHash64();
        foreach (var index in Indexes.OrderBy(i => i.Name))
        {
            hasher.Append(MemoryMarshal.AsBytes(index.Name.AsSpan()));
            if (index is IVersionedIndex v)
            {
                hasher.Append([0xFF]);
                hasher.Append(MemoryMarshal.AsBytes(v.Version.ToString().AsSpan()));
            }
            hasher.Append([0x00]);
        }

        return hasher.GetCurrentHashAsUInt64().ToString("x");
    }

    private async Task<bool> TryCheckCacheMarkerAsync(string cacheKey)
    {
        try
        {
            return await _configureIndexesCache.ExistsAsync(cacheKey).AnyContext();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(ex, "Error checking configure-indexes cache marker: {Message}", ex.Message);
            return false;
        }
    }

    private async Task TrySetCacheMarkerAsync(string cacheKey)
    {
        try
        {
            await _configureIndexesCache.SetAsync(cacheKey, true, TimeSpan.FromMinutes(5)).AnyContext();
            _logger.LogInformation("Index configuration complete, marker set for 5 minutes");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(ex, "Error setting configure-indexes cache marker: {Message}", ex.Message);
        }
    }

    private async Task TryRemoveCacheMarkerAsync()
    {
        try
        {
            await _configureIndexesCache.RemoveAllAsync().AnyContext();
        }
        catch (Exception ex)
        {
            // Cache-provider cancellation is also a cleanup failure, not a replacement for the migration's
            // original exception. The cache operation does not receive the migration's cancellation token.
            _logger.LogWarning(ex, "Error removing configure-indexes cache marker: {Message}", ex.Message);
        }
    }

    public virtual void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        // ElasticsearchClientSettings implements IDisposable internally but doesn't expose it
        // on its public API, so we must cast to IDisposable to release its underlying resources.
        if (_client.IsValueCreated)
            (_client.Value.ElasticsearchClientSettings as IDisposable)?.Dispose();

        if (_shouldDisposeCache)
            Cache.Dispose();

        if (_shouldDisposeMessageBus && MessageBus is IDisposable disposableMessageBus)
            disposableMessageBus.Dispose();

        foreach (var index in Indexes)
            index.Dispose();
    }
}
