using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Linq.Expressions;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Exceptionless.DateTimeExtensions;
using Foundatio.Caching;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Utility;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

public class DailyIndex : VersionedIndex
{
    protected static readonly CultureInfo EnUs = new("en-US");
    private readonly List<IndexAliasAge> _aliases = new();
    private readonly Lazy<IReadOnlyCollection<IndexAliasAge>> _frozenAliases;
    private readonly ICacheClient _aliasCache;
    private TimeSpan? _maxIndexAge;
    protected readonly Func<object, DateTime> _getDocumentDateUtc;
    protected readonly string[] _defaultIndexes;
    private readonly ConcurrentDictionary<DateTime, byte> _ensuredDates = new();

    public DailyIndex(IElasticConfiguration configuration, string name, int version = 1, Func<object, DateTime>? getDocumentDateUtc = null)
        : base(configuration, name, version)
    {
        AddAlias(Name);
        _frozenAliases = new Lazy<IReadOnlyCollection<IndexAliasAge>>(() => _aliases.AsReadOnly());
        _aliasCache = new ScopedCacheClient(configuration.Cache, "alias");
        _defaultIndexes = new[] { Name };
        HasMultipleIndexes = true;

        if (getDocumentDateUtc is not null)
            _getDocumentDateUtc = document =>
            {
                var date = getDocumentDateUtc(document);
                return date != DateTime.MinValue ? date : DefaultDocumentDateFunc(document);
            };
        else
            _getDocumentDateUtc = DefaultDocumentDateFunc;
    }

    private readonly Func<object, DateTime> DefaultDocumentDateFunc = (document) =>
    {
        return document switch
        {
            null => throw new ArgumentNullException(nameof(document)),
            // This is also called when trying to create the document id.
            IIdentity { Id: not null } identityDoc when ObjectId.TryParse(identityDoc.Id, out var objectId) && objectId.CreationTime != DateTime.MinValue => objectId.CreationTime,
            IHaveCreatedDate createdDoc when createdDoc.CreatedUtc != DateTime.MinValue => createdDoc.CreatedUtc,
            _ => throw new ArgumentException("Unable to get document date.", nameof(document)),
        };
    };

    /// <summary>
    /// This should never be negative or less than the index time period (day or a month)
    /// </summary>
    public TimeSpan? MaxIndexAge
    {
        get => _maxIndexAge;
        set
        {
            if (value.HasValue && value.Value <= TimeSpan.Zero)
                throw new ArgumentException($"{nameof(MaxIndexAge)} must be positive");

            _maxIndexAge = value;
        }
    }

    public bool DiscardExpiredIndexes { get; set; } = true;

    protected virtual DateTime GetIndexExpirationDate(DateTime utcDate)
    {
        return MaxIndexAge.HasValue && MaxIndexAge > TimeSpan.Zero ? utcDate.EndOfDay().SafeAdd(MaxIndexAge.Value) : DateTime.MaxValue;
    }

    public IReadOnlyCollection<IndexAliasAge> Aliases => _frozenAliases.Value;

    public void AddAlias(string name, TimeSpan? maxAge = null)
    {
        _aliases.Add(new IndexAliasAge
        {
            Name = name,
            MaxAge = maxAge ?? TimeSpan.MaxValue
        });
    }

    public override Task ConfigureAsync() => Task.CompletedTask;

    protected override async Task CreateAliasAsync(string index, string name)
    {
        await base.CreateAliasAsync(index, name).AnyContext();

        var utcDate = GetIndexDate(index);
        string alias = GetIndexByDate(utcDate);
        var indexExpirationUtcDate = GetIndexExpirationDate(utcDate);
        var expires = indexExpirationUtcDate < DateTime.MaxValue ? indexExpirationUtcDate : (DateTime?)null;
        await _aliasCache.SetAsync(alias, alias, expires).AnyContext();
    }

    protected string DateFormat { get; set; } = "yyyy.MM.dd";

    public string GetVersionedIndex(DateTime utcDate, int? version = null)
    {
        if (version == null || version < 0)
            version = Version;

        return $"{Name}-v{version}-{utcDate.ToString(DateFormat)}";
    }

    protected override DateTime GetIndexDate(string index)
    {
        ReadOnlySpan<char> canonicalName = CompatibilityIndexName.GetCanonicalNameSpan(index, Name);
        int offset = Name.Length + 2;
        if (canonicalName.Length <= offset
            || !canonicalName.StartsWith(Name.AsSpan(), StringComparison.Ordinal)
            || canonicalName[Name.Length] is not '-'
            || canonicalName[Name.Length + 1] is not 'v')
        {
            return DateTime.MaxValue;
        }

        int versionStart = offset;
        while (offset < canonicalName.Length && canonicalName[offset] is >= '0' and <= '9')
            offset++;

        if (offset > versionStart
            && offset < canonicalName.Length - 1
            && canonicalName[offset] is '-'
            && DateTime.TryParseExact(canonicalName[(offset + 1)..], DateFormat.AsSpan(), EnUs, DateTimeStyles.AdjustToUniversal, out var result))
        {
            return DateTime.SpecifyKind(result.Date, DateTimeKind.Utc);
        }

        return DateTime.MaxValue;
    }

    protected override string GetCompatibilityIndexPattern()
    {
        return $"{Name}-v*-*";
    }

    protected internal override bool IsNativeIndexName(ReadOnlySpan<char> sourceIndex)
    {
        if (!base.IsNativeIndexName(sourceIndex))
            return false;

        int offset = Name.Length + 2;
        while (offset < sourceIndex.Length && sourceIndex[offset] is >= '0' and <= '9')
            offset++;

        return offset < sourceIndex.Length - 1
            && sourceIndex[offset] is '-'
            && DateTime.TryParseExact(sourceIndex[(offset + 1)..], DateFormat.AsSpan(), EnUs, DateTimeStyles.AdjustToUniversal, out _);
    }

    protected async Task EnsureDateIndexAsync(DateTime utcDate)
    {
        utcDate = utcDate.Date;
        if (_ensuredDates.ContainsKey(utcDate))
            return;

        var indexExpirationUtcDate = GetIndexExpirationDate(utcDate);
        if (Configuration.TimeProvider.GetUtcNow().UtcDateTime > indexExpirationUtcDate)
            throw new ArgumentException($"Index max age exceeded: {indexExpirationUtcDate}", nameof(utcDate));

        var expires = indexExpirationUtcDate < DateTime.MaxValue ? indexExpirationUtcDate : (DateTime?)null;
        string unversionedIndexAlias = GetIndexByDate(utcDate);
        if (await _aliasCache.ExistsAsync(unversionedIndexAlias).AnyContext())
        {
            _ensuredDates[utcDate] = 0;
            return;
        }

        if (await AliasExistsAsync(unversionedIndexAlias).AnyContext())
        {
            _ensuredDates[utcDate] = 0;
            await _aliasCache.SetAsync(unversionedIndexAlias, unversionedIndexAlias, expires).AnyContext();
            return;
        }

        // try creating the index.
        string index = GetVersionedIndex(utcDate);
        await CreateIndexAsync(index, descriptor =>
        {
            ConfigureIndex(descriptor);
            // Add dated alias (e.g., daily-logevents-2025.12.01)
            descriptor.AddAlias(unversionedIndexAlias, a => { });
            // Add configured time-based aliases (includes base Name alias and any configured aliases like daily-logevents-today)
            foreach (var alias in Aliases.Where(a => ShouldCreateAlias(utcDate, a)))
                descriptor.AddAlias(alias.Name, a => { });
        }).AnyContext();

        _ensuredDates[utcDate] = 0;
        await _aliasCache.SetAsync(unversionedIndexAlias, unversionedIndexAlias, expires).AnyContext();
    }

    protected virtual bool ShouldCreateAlias(DateTime documentDateUtc, IndexAliasAge alias)
    {
        if (alias.MaxAge == TimeSpan.MaxValue)
            return true;

        return Configuration.TimeProvider.GetUtcNow().UtcDateTime.Date.SafeSubtract(alias.MaxAge) <= documentDateUtc.EndOfDay();
    }

    public override async Task<int> GetCurrentVersionAsync()
    {
        var indexes = await GetIndexesAsync().AnyContext();
        if (indexes.Count == 0)
            return Version;

        var nonExpiredIndexes = indexes
            .Where(i => Configuration.TimeProvider.GetUtcNow().UtcDateTime <= GetIndexExpirationDate(i.DateUtc))
            .ToList();

        // First try to find indexes that have a valid dated alias (CurrentVersion >= 0)
        var indexesWithAlias = nonExpiredIndexes
            .Where(i => i.CurrentVersion >= 0)
            .Select(i => i.CurrentVersion)
            .OrderBy(v => v)
            .ToList();

        if (indexesWithAlias.Count > 0)
            return indexesWithAlias.First();

        // Fall back to oldest index version if no aliases exist
        var allVersions = nonExpiredIndexes
            .Select(i => i.Version)
            .OrderBy(v => v)
            .ToList();

        return allVersions.Count > 0 ? allVersions.First() : Version;
    }

    public virtual string[] GetIndexes(DateTime? utcStart, DateTime? utcEnd)
    {
        if (!utcStart.HasValue)
            utcStart = Configuration.TimeProvider.GetUtcNow().UtcDateTime;

        if (!utcEnd.HasValue || utcEnd.Value < utcStart)
            utcEnd = Configuration.TimeProvider.GetUtcNow().UtcDateTime;

        var utcStartOfDay = utcStart.Value.StartOfDay();
        var utcEndOfDay = utcEnd.Value.EndOfDay();
        var period = utcEndOfDay - utcStartOfDay;
        if ((MaxIndexAge.HasValue && period > MaxIndexAge.Value) || period.GetTotalMonths() >= 3)
            return Array.Empty<string>();

        // TODO: Look up aliases that fit these ranges.
        var indices = new List<string>();
        for (var current = utcStartOfDay; current <= utcEndOfDay; current = current.AddDays(1))
            indices.Add(GetIndexByDate(current));

        return indices.ToArray();
    }

    public override Task DeleteAsync()
    {
        return DeleteIndexAsync($"{Name}-v*");
    }

    private protected override bool MatchesWildcardDeleteTarget(string index, IReadOnlyDictionary<string, Alias>? aliases)
    {
        if (base.MatchesWildcardDeleteTarget(index, aliases))
            return true;

        if (!base.IsNativeIndexName(index.AsSpan()) || index.EndsWith(ErrorIndexSuffix, StringComparison.Ordinal))
            return false;

        DateTime date = GetIndexDate(index);
        return date != DateTime.MaxValue && GetIndexVersion(index) >= 0 && aliases.HasCanonicalCompatibilityAlias(GetIndexByDate(date));
    }

    /// <inheritdoc />
    public override async Task ReindexAsync(Func<int, string?, Task>? progressCallbackAsync = null)
    {
        var cancellationToken = ReindexCancellationToken;
        await using var lease = await TryAcquireReindexLeaseAsync(cancellationToken).AnyContext();
        if (lease is null)
            return;

        var indexes = await GetIndexesAsync(lease.CurrentVersion).AnyContext();
        if (indexes.Count == 0)
            return;

        var reindexer = new ElasticReindexer(Configuration.Client, Configuration.Serializer, Configuration.TimeProvider, Configuration.ResiliencePolicyProvider, _logger);
        foreach (var index in indexes)
        {
            if (Configuration.TimeProvider.GetUtcNow().UtcDateTime > GetIndexExpirationDate(index.DateUtc))
                continue;

            if (index.CurrentVersion > Version)
                continue;

            var reindexWorkItem = new ReindexWorkItem
            {
                OldIndex = index.Index,
                NewIndex = GetVersionedIndex(GetIndexDate(index.Index), Version),
                Alias = Name,
                Script = GetReindexScripts(index.Version),
                TimestampField = GetTimeStampField(),
                ReindexBatchSize = ReindexBatchSize,
                ReindexRequestsPerSecond = ReindexRequestsPerSecond,

                // Each dated alias becomes writable on its new index before the next partition is blocked.
                QuiesceSource = QuiesceSourceOnReindex
            };

            reindexWorkItem.DeleteOld = DiscardIndexesOnReindex && reindexWorkItem.OldIndex != reindexWorkItem.NewIndex;

            // attempt to create the index. If it exists the index will not be created.
            await CreateIndexAsync(reindexWorkItem.NewIndex, ConfigureIndex).AnyContext();

            await lease.Lock.RenewAsync().AnyContext();
            await reindexer.ReindexAsync(reindexWorkItem, progressCallbackAsync, lease.Lock, cancellationToken).AnyContext();
        }
    }

    /// <summary>
    /// Updates the date aliases and, optionally, deletes expired partitions.
    /// </summary>
    /// <remarks>
    /// The alias update takes the same <c>reindex:{alias}</c> lock a reindex holds, because the two rewrite the
    /// same aliases and cannot safely interleave: which partition each alias should point at is decided from a
    /// snapshot of the index list, so a reindex that flips a partition's alias after that snapshot was read
    /// would have its cutover reverted — and because a partition whose version no longer matches its current
    /// version has its aliases <em>removed</em>, the partition can end up with no alias at all and simply stop
    /// being queried. The snapshot is therefore read <em>under</em> the lock, since reading it outside would
    /// reintroduce exactly the staleness the lock prevents. When a reindex holds the lock the alias update is
    /// skipped rather than waited on: maintenance is periodic and idempotent, so the next run picks it up.
    /// <para>
    /// Expired-partition deletion is not gated on this alias-maintenance lock. Reindexing skips partitions
    /// already expired when enumerated, but a partition can expire during a long copy. Coordinate retention
    /// with migrations near an expiration boundary; the alias lock alone does not protect against deletion.
    /// </para>
    /// </remarks>
    public override async Task MaintainAsync(bool includeOptionalTasks = true)
    {
        IList<IndexInfo>? indexes = null;
        await using (var maintenanceLock = await TryAcquireMaintenanceLockAsync().AnyContext())
        {
            if (maintenanceLock is not null)
            {
                indexes = await GetOwnedMaintenanceIndexesAsync().AnyContext();
                if (indexes.Count > 0)
                    await UpdateAliasesAsync(indexes).AnyContext();
            }
        }

        if (!includeOptionalTasks || !DiscardExpiredIndexes || !MaxIndexAge.HasValue || MaxIndexAge <= TimeSpan.Zero)
            return;

        // Re-read only when the alias update was skipped, so each path makes a single call.
        indexes ??= await GetOwnedMaintenanceIndexesAsync().AnyContext();
        if (indexes.Count > 0)
            await DeleteOldIndexesAsync(indexes).AnyContext();
    }

    private async Task<IList<IndexInfo>> GetOwnedMaintenanceIndexesAsync()
        => (await GetIndexesAsync().AnyContext()).Where(index => index.IsOwnedForMaintenance).ToList();

    protected virtual async Task UpdateAliasesAsync(IList<IndexInfo> indexes)
    {
        if (indexes.Count == 0)
            return;

        var aliasActions = new List<IndexUpdateAliasesAction>(indexes.Count * (Aliases.Count + 1));

        foreach (var indexGroup in indexes.OrderBy(i => i.Version).GroupBy(i => i.DateUtc))
        {
            var indexExpirationDate = GetIndexExpirationDate(indexGroup.Key);

            // After reindexing, a retained older partition may have no dated alias.
            if (Configuration.TimeProvider.GetUtcNow().UtcDateTime < indexExpirationDate &&
                !indexGroup.Any(index => index.CurrentVersion >= 0))
            {
                var oldestIndex = indexGroup.First();
                try
                {
                    await CreateAliasAsync(oldestIndex.Index, GetIndexByDate(indexGroup.Key)).AnyContext();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error setting current index version. Will use oldest index version: {OldestIndexVersion}", oldestIndex.Version);
                }

                foreach (var indexInfo in indexGroup)
                    indexInfo.CurrentVersion = oldestIndex.Version;
            }

            foreach (var index in indexGroup)
            {
                if (Configuration.TimeProvider.GetUtcNow().UtcDateTime >= indexExpirationDate || index.Version != index.CurrentVersion)
                {
                    foreach (var alias in Aliases)
                    {
                        aliasActions.Add(new IndexUpdateAliasesAction { Remove = new RemoveAction { Index = index.Index, Alias = alias.Name } });
                    }

                    continue;
                }

                foreach (var alias in Aliases)
                {
                    if (ShouldCreateAlias(indexGroup.Key, alias))
                        aliasActions.Add(new IndexUpdateAliasesAction { Add = new AddAction { Index = index.Index, Alias = alias.Name } });
                    else
                        aliasActions.Add(new IndexUpdateAliasesAction { Remove = new RemoveAction { Index = index.Index, Alias = alias.Name } });
                }
            }
        }

        if (aliasActions.Count == 0)
            return;

        var response = await Configuration.Client.Indices.UpdateAliasesAsync(u => u.Actions(aliasActions)).AnyContext();

        if (response.IsValidResponse)
        {
            _logger.LogRequest(response);
        }
        else
        {
            if (response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
                return;

            throw new DocumentException(response.GetErrorMessage("Error updating aliases"), response.OriginalException());
        }
    }

    protected virtual async Task DeleteOldIndexesAsync(IList<IndexInfo> indexes)
    {
        if (indexes.Count == 0 || !MaxIndexAge.HasValue || MaxIndexAge <= TimeSpan.Zero)
            return;

        var sw = new Stopwatch();
        foreach (var index in indexes.Where(i => Configuration.TimeProvider.GetUtcNow().UtcDateTime > GetIndexExpirationDate(i.DateUtc)))
        {
            sw.Restart();
            try
            {
                await DeleteIndexAsync(index.Index).AnyContext();
                _logger.LogInformation("Deleted index {Index} of age {Age:g} in {Duration:g}", index.Index,
                    Configuration.TimeProvider.GetUtcNow().UtcDateTime.Subtract(index.DateUtc), sw.Elapsed);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error deleting index {Index} of age {Age:g} in {Duration:g}", index.Index,
                    Configuration.TimeProvider.GetUtcNow().UtcDateTime.Subtract(index.DateUtc), sw.Elapsed);
            }

            sw.Stop();
        }
    }

    protected override async Task DeleteIndexAsync(string name)
    {
        await base.DeleteIndexAsync(name).AnyContext();

        if (name.EndsWith('*'))
        {
            await _aliasCache.RemoveAllAsync().AnyContext();
            _ensuredDates.Clear();
        }
        else
        {
            await _aliasCache.RemoveAsync(GetIndexByDate(GetIndexDate(name))).AnyContext();
        }
    }

    public override string[] GetIndexesByQuery(IRepositoryQuery query)
    {
        var indexes = GetIndexes(query);
        return indexes.Count > 0 ? indexes.ToArray() : _defaultIndexes;
    }

    private HashSet<string> GetIndexes(IRepositoryQuery query)
    {
        var indexes = new HashSet<string>();

        var elasticIndexes = query.GetElasticIndexes();
        if (elasticIndexes.Count > 0)
            indexes.AddRange(elasticIndexes);

        var utcStart = query.GetElasticIndexesStartUtc();
        var utcEnd = query.GetElasticIndexesEndUtc();
        if (utcStart.HasValue || utcEnd.HasValue)
            indexes.AddRange(GetIndexes(utcStart, utcEnd));

        return indexes;
    }

    protected override string GetIndexByDate(DateTime date)
    {
        return $"{Name}-{date.ToString(DateFormat)}";
    }

    protected override ElasticMappingResolver CreateMappingResolver()
    {
        return ElasticMappingResolver.Create(GetLatestIndexMapping, Configuration.Client.Infer, _logger);
    }

    protected TypeMapping? GetLatestIndexMapping()
    {
        string filter = $"{Name}-v{Version}-*";
        var indicesResponse = Configuration.Client.Indices.Get((Indices)(IndexName)filter, d => d.LimitToNamesAndAliases().ExpandWildcards(ExpandWildcard.Open, ExpandWildcard.Hidden).IgnoreUnavailable());
        if (!indicesResponse.IsValidResponse)
        {
            if (indicesResponse.ElasticsearchServerError?.Status == 404)
                return null;

            throw new RepositoryException(indicesResponse.GetErrorMessage($"Error getting latest index mapping {filter}"), indicesResponse.OriginalException());
        }

        var latestIndex = indicesResponse.Indices
            .Where(i => IsDiscoveryCandidate(i.Key, i.Value))
            .Select(i =>
            {
                string indexName = i.Key;
                return new IndexInfo { DateUtc = GetIndexDate(indexName), Index = indexName, Version = GetIndexVersion(indexName) };
            })
            .Where(i => i.Version == Version && i.DateUtc != DateTime.MaxValue)
            .OrderByDescending(i => i.DateUtc)
            .FirstOrDefault();

        if (latestIndex == null)
            return null;

        var mappingResponse = Configuration.Client.Indices.GetMapping(new GetMappingRequest(latestIndex.Index));
        _logger.LogTrace("GetMapping: {Request}", mappingResponse.GetRequest(false, true));

        if (!mappingResponse.IsValidResponse)
        {
            if (mappingResponse.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
            {
                _logger.LogWarning("Index {Index} not found when getting mapping", latestIndex.Index);
                return null;
            }

            _logger.LogError("Error getting mapping for {Index}: {Error}", latestIndex.Index, mappingResponse.ElasticsearchServerError);
            return null;
        }

        // use first returned mapping because index could have been an index alias
        var mapping = mappingResponse.Mappings.Values.FirstOrDefault()?.Mappings;
        return mapping;
    }

    public override string GetIndex(object target)
    {
        if (target == null)
            throw new ArgumentNullException(nameof(target));

        if (target is DateTimeOffset dto)
            return GetIndexByDate(dto.UtcDateTime);

        if (target is DateTime dt)
            return GetIndexByDate(dt);

        if (target is Id id)
        {
            if (!ObjectId.TryParse(id.Value, out var objectId))
                throw new ArgumentException("Unable to parse ObjectId", nameof(id));

            return GetIndexByDate(objectId.CreationTime);
        }

        if (target is ObjectId oid)
            return GetIndexByDate(oid.CreationTime);

        if (target is string { Length: 24 } stringId && ObjectId.TryParse(stringId, out var stringObjectId))
            return GetIndexByDate(stringObjectId.CreationTime);

        if (_getDocumentDateUtc == null)
            throw new ArgumentException("Unable to get document index", nameof(target));

        var date = _getDocumentDateUtc(target);
        return GetIndexByDate(date);
    }

    public override string CreateDocumentId(object document)
    {
        if (_getDocumentDateUtc != null)
        {
            var date = _getDocumentDateUtc(document);
            if (date != DateTime.MinValue)
                return ObjectId.GenerateNewId(date).ToString();
        }

        return base.CreateDocumentId(document);
    }

    public override Task EnsureIndexAsync(object? target)
    {
        if (target == null)
            throw new ArgumentNullException(nameof(target));

        if (target is DateTime dt)
            return EnsureDateIndexAsync(dt);

        if (target is Id id)
        {
            if (!ObjectId.TryParse(id.Value, out var objectId))
                throw new ArgumentException("Unable to parse ObjectId", nameof(id));

            return EnsureDateIndexAsync(objectId.CreationTime);
        }

        if (target is ObjectId oid)
        {
            return EnsureDateIndexAsync(oid.CreationTime);
        }

        if (_getDocumentDateUtc == null)
            throw new ArgumentException("Unable to get document index", nameof(target));

        var date = _getDocumentDateUtc(target);
        return EnsureDateIndexAsync(date);
    }

    public override void Dispose()
    {
        _ensuredDates.Clear();
        base.Dispose();
    }

    [DebuggerDisplay("Name: {Name} Max Age: {MaxAge}")]
    public class IndexAliasAge
    {
        public string Name { get; set; } = null!;
        public TimeSpan MaxAge { get; set; }
    }
}

public class DailyIndex<T> : DailyIndex, IIndex<T> where T : class
{
    private static readonly string _typeName = typeof(T).Name.ToLower();

    public DailyIndex(IElasticConfiguration configuration, string? name = null, int version = 1, Func<object, DateTime>? getDocumentDateUtc = null) : base(configuration, name ?? _typeName, version, getDocumentDateUtc)
    {
    }

    protected override ElasticMappingResolver CreateMappingResolver()
    {
        return ElasticMappingResolver.Create<T>(ConfigureIndexMapping, Configuration.Client.Infer, GetLatestIndexMapping, _logger);
    }

    public virtual void ConfigureIndexMapping(TypeMappingDescriptor<T> map)
    {
        map.Properties(p => p.SetupDefaults());
    }

    public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
    {
        base.ConfigureIndex(idx);
        idx.Mappings<T>(f =>
        {
            if (CustomFieldTypes.Count > 0)
            {
                f.DynamicTemplates(d =>
                {
                    foreach (var customFieldType in CustomFieldTypes.Values)
                        d.Add($"idx_{customFieldType.Type}", df => df.PathMatch("idx.*").Match($"{customFieldType.Type}-*").Mapping(customFieldType.ConfigureMapping<T>()));
                });
            }

            ConfigureIndexMapping(f);
        });
    }

    public override void ConfigureSettings(ElasticsearchClientSettings settings)
    {
        settings.DefaultMappingFor<T>(d => d.IndexName(Name));
    }

    protected override string? GetTimeStampField()
    {
        if (typeof(IHaveDates).IsAssignableFrom(typeof(T)))
            return InferField(f => ((IHaveDates)f).UpdatedUtc);

        if (typeof(IHaveCreatedDate).IsAssignableFrom(typeof(T)))
            return InferField(f => ((IHaveCreatedDate)f).CreatedUtc);

        return null;
    }

    public Inferrer Infer => Configuration.Client.Infer;
    public string InferField(Expression<Func<T, object?>> objectPath) => Infer.Field(objectPath);
    public string InferPropertyName(Expression<Func<T, object?>> objectPath) => Infer.PropertyName(objectPath);
}
