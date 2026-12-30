using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Linq.Expressions;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.MGet;
using Elastic.Clients.Elasticsearch.Core.Search;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Transport.Products.Elasticsearch;
using Foundatio.Caching;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Elasticsearch.Utility;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Foundatio.Resilience;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using ChangeType = Foundatio.Repositories.Models.ChangeType;

namespace Foundatio.Repositories.Elasticsearch;

public abstract class ElasticReadOnlyRepositoryBase<T> : ISearchableReadOnlyRepository<T>, ISupportPointInTime, IDisposable where T : class, new()
{
    protected static readonly bool HasIdentity = typeof(IIdentity).IsAssignableFrom(typeof(T));
    protected static readonly bool HasDates = typeof(IHaveDates).IsAssignableFrom(typeof(T));
    protected static readonly bool HasCreatedDate = typeof(IHaveCreatedDate).IsAssignableFrom(typeof(T));
    protected static readonly bool SupportsSoftDeletes = typeof(ISupportSoftDeletes).IsAssignableFrom(typeof(T));
    protected static readonly bool HasVersion = typeof(IVersioned).IsAssignableFrom(typeof(T));
    protected static readonly bool HasCustomFields = typeof(IHaveCustomFields).IsAssignableFrom(typeof(T)) || typeof(IHaveVirtualCustomFields).IsAssignableFrom(typeof(T));
    protected static readonly string EntityTypeName = typeof(T).Name;
    protected static readonly IReadOnlyCollection<T> EmptyList = new List<T>(0).AsReadOnly();
    private readonly List<Lazy<Field>> _defaultExcludes = new();
    private readonly List<Lazy<Field>> _requiredFields = new();
    protected IReadOnlyList<Lazy<Field>> RequiredFields => _requiredFields;
    protected readonly Lazy<string>? _idField;
    protected readonly Lazy<string>? _updatedUtcField;
    private readonly Lazy<Field>? _isDeletedField;

    protected readonly ILogger _logger;
    protected readonly Lazy<ElasticsearchClient> _lazyClient;
    protected ElasticsearchClient _client => _lazyClient.Value;
    protected readonly IResiliencePolicyProvider _resiliencePolicyProvider;
    protected readonly IResiliencePolicy _resiliencePolicy;

    private ScopedCacheClient _scopedCacheClient = null!;
    private readonly CancellationTokenSource _disposedCancellationTokenSource = new();
    private int _disposed;
    protected CancellationToken DisposedCancellationToken => _disposedCancellationTokenSource.Token;

    protected ElasticReadOnlyRepositoryBase(IIndex index)
    {
        ElasticIndex = index;
        if (HasIdentity)
            _idField = new Lazy<string>(() => InferField(d => ((IIdentity)d).Id) ?? "id");
        if (HasDates)
            _updatedUtcField = new Lazy<string>(() => InferField(d => ((IHaveDates)d).UpdatedUtc));
        if (SupportsSoftDeletes)
        {
            _isDeletedField = new Lazy<Field>(() => new Field(InferField(d => ((ISupportSoftDeletes)d).IsDeleted) ?? "isDeleted"));
            _requiredFields.Add(_isDeletedField);
        }
        _lazyClient = new Lazy<ElasticsearchClient>(() => index.Configuration.Client);

        SetCacheClient(index.Configuration.Cache);
        _logger = index.Configuration.LoggerFactory.CreateLogger(GetType());

        _resiliencePolicyProvider = index.Configuration.ResiliencePolicyProvider;
        _resiliencePolicy = _resiliencePolicyProvider.GetPolicy([GetType()], fallback => fallback.WithUnhandledException<DocumentNotFoundException>().WithUnhandledException<DuplicateDocumentException>(), _logger, ElasticIndex.Configuration.TimeProvider);
    }

    protected IIndex ElasticIndex { get; private set; }
    protected Func<T, string>? GetParentIdFunc { get; set; }

    protected Inferrer Infer => ElasticIndex.Configuration.Client.Infer;
    protected string InferField(Expression<Func<T, object?>> objectPath) => Infer.Field(objectPath);
    protected string InferPropertyName(Expression<Func<T, object?>> objectPath) => Infer.PropertyName(objectPath);
    protected bool HasParent { get; set; } = false;

    protected Consistency DefaultConsistency { get; set; } = Consistency.Eventual;
    protected TimeSpan DefaultCacheExpiration { get; set; } = TimeSpan.FromSeconds(60 * 5);
    protected int DefaultPageLimit { get; set; } = 10;
    protected int MaxPageLimit { get; set; } = 10000;
    protected Microsoft.Extensions.Logging.LogLevel DefaultQueryLogLevel { get; set; } = Microsoft.Extensions.Logging.LogLevel.Trace;

    public Task<T?> GetByIdAsync(Id id, CommandOptionsDescriptor<T>? options)
    {
        return GetByIdAsync(id, options?.Configure());
    }

    public virtual async Task<T?> GetByIdAsync(Id id, ICommandOptions? options = null)
    {
        if (String.IsNullOrEmpty(id.Value))
            return null;

        options = ConfigureOptions(options?.As<T>());

        await OnBeforeGetAsync(new Ids(id), options, typeof(T)).AnyContext();

        if (IsCacheEnabled && options.ShouldReadCache() && CanAnswerFromCache(options))
        {
            var value = await GetCachedFindHit(id, options.GetCacheKey()).AnyContext();

            var cachedDoc = value?.Document;
            if (cachedDoc is not null)
            {
                _logger.LogTrace("Cache hit: type={EntityType} key={Id}", EntityTypeName, id);

                return ShouldReturnDocument(cachedDoc, options) ? cachedDoc : null;
            }
        }

        // we don't have the parent id so we have to do a query
        if (HasParent && id.Routing == null)
            return await FindByIdAsync(id, options).AnyContext();

        var request = new GetRequest(ElasticIndex.GetIndex(id), id.Value);

        if (id.Routing != null)
            request.Routing = id.Routing;

        ConfigureGetRequest(request, options);
        var response = await _client.GetAsync<T>(request).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() != 404)
            throw new DocumentException(response.GetErrorMessage($"Error getting document {id.Value}"), response.OriginalException());

        var findHit = response.Found ? response.ToFindHit() : null;

        if (IsCacheEnabled && options.ShouldUseCache())
            await CacheReadAsync([findHit ?? new FindHit<T>(id, null, 0)], options).AnyContext();

        var doc = findHit?.Document;
        return ShouldReturnDocument(doc, options) ? doc : null;
    }

    private async Task<T?> FindByIdAsync(Id id, ICommandOptions options)
    {
        // The cache was already checked, and FindOneAsync requires a cache key when caching is enabled.
        var query = NewQuery().Id(id.Value);
        var findOptions = options.Clone().Cache(false).ReadCache(false);
        var findHit = await FindOneAsync(query, findOptions).AnyContext();

        if (findHit.Document is not null && IsCacheEnabled && options.ShouldUseCache())
            await CacheReadAsync([findHit], options, query, findOptions).AnyContext();

        return findHit.Document;
    }

    public Task<IReadOnlyCollection<T>> GetByIdsAsync(Ids ids, CommandOptionsDescriptor<T>? options)
    {
        return GetByIdsAsync(ids, options?.Configure());
    }

    public virtual async Task<IReadOnlyCollection<T>> GetByIdsAsync(Ids ids, ICommandOptions? options = null)
    {
        var idList = ids?.Distinct().Where(i => !String.IsNullOrEmpty(i)).ToList();
        if (idList == null || idList.Count == 0)
            return EmptyList;

        if (!HasIdentity)
            throw new NotSupportedException("Model type must implement IIdentity.");

        options = ConfigureOptions(options?.As<T>());

        await OnBeforeGetAsync(new Ids(idList), options, typeof(T)).AnyContext();

        var hits = new List<FindHit<T>>();
        var itemsToFind = idList.ToHashSet();
        if (IsCacheEnabled && options.ShouldReadCache() && CanAnswerFromCache(options))
        {
            foreach (var cachedHit in await GetCachedFindHit(idList, options.GetCacheKey()).AnyContext())
                AddFoundHit(cachedHit, hits, itemsToFind);
        }
        int cachedCount = hits.Count;

        if (itemsToFind.Count == 0)
            return hits.Where(h => ShouldReturnDocument(h.Document, options)).Select(h => h.Document!).ToList().AsReadOnly();

        // Build MultiGetOperation objects for each ID
        var itemsForMultiGet = itemsToFind.Where(i => i.Routing != null || !HasParent).ToList();
        List<MultiGetError>? itemErrors = null;
        if (itemsForMultiGet.Count > 0)
        {
            var docOperations = itemsForMultiGet
                .Select(id =>
                {
                    var op = new MultiGetOperation(id.Value) { Index = ElasticIndex.GetIndex(id) };
                    if (id.Routing != null)
                        op.Routing = id.Routing;
                    return op;
                })
                .ToList();

            var multiGet = new MultiGetRequestDescriptor().Docs(docOperations);

            ConfigureMultiGetRequest(multiGet, options);
            var multiGetResults = await _client.MultiGetAsync<T>(multiGet).AnyContext();
            _logger.LogRequest(multiGetResults, options.GetQueryLogLevel());

            if (!multiGetResults.IsValidResponse)
                throw new DocumentException(multiGetResults.GetErrorMessage("Error getting documents"), multiGetResults.OriginalException());

            // An ID with and without its routing can both find the same document.
            foreach (var findHit in multiGetResults.ToFindHits(_logger).DistinctBy(h => (h.Id, h.Routing)))
                AddFoundHit(findHit, hits, itemsToFind);

            if (itemsToFind.Count > 0)
                itemErrors = multiGetResults.GetItemErrors();
        }

        // fallback to doing a find
        IRepositoryQuery? searchQuery = null;
        ICommandOptions? searchOptions = null;
        if (itemsToFind.Count > 0 && (HasParent || ElasticIndex.HasMultipleIndexes))
            (searchQuery, searchOptions) = await FindRemainingItemsAsync(itemsToFind, hits, options).AnyContext();

        if (itemErrors is { Count: > 0 })
        {
            var missingIds = itemsToFind.Select(id => id.Value).ToHashSet();
            itemErrors.RemoveAll(e => !missingIds.Contains(e.Id));
            if (itemErrors.Count > 0 && options.ShouldThrowOnMultiGetErrors())
                throw new DocumentException(GetMultiGetErrorMessage(itemErrors)) { Data = { ["MultiGetErrors"] = itemErrors.AsReadOnly() } };

            // A document that could not be read may still exist, so it must not be cached as not found.
            missingIds.ExceptWith(itemErrors.Select(e => e.Id));
            itemsToFind.RemoveWhere(id => !missingIds.Contains(id.Value));
        }

        if (IsCacheEnabled && options.ShouldUseCache())
        {
            // Add null markers for IDs that were not found (to cache the "not found" result)
            foreach (var id in itemsToFind)
                hits.Add(new FindHit<T>(id, null, 0));

            bool hasHitsFromKey = cachedCount > 0 && options.HasCacheKey();
            var hitsToCache = hasHitsFromKey ? hits : hits.GetRange(cachedCount, hits.Count - cachedCount);
            await CacheReadAsync(hitsToCache, options, searchQuery, searchOptions, hasHitsFromKey).AnyContext();
        }

        return hits.Where(h => ShouldReturnDocument(h.Document, options)).Select(h => h.Document!).ToList().AsReadOnly();
    }

    /// <summary>
    /// Searches for the IDs that are still missing and moves the ones it finds from <paramref name="itemsToFind"/> to <paramref name="hits"/>.
    /// </summary>
    /// <returns>A search that found partial documents if there is one, otherwise the last search that found documents, or nulls if none did.</returns>
    private async Task<(IRepositoryQuery? Query, ICommandOptions? Options)> FindRemainingItemsAsync(HashSet<Id> itemsToFind, List<FindHit<T>> hits, ICommandOptions options)
    {
        // An ID usually matches one document, so this many IDs fit on one page of results.
        const int batchSize = 1000;
        IRepositoryQuery? searchQuery = null;
        ICommandOptions? searchOptions = null;
        var requestedIds = itemsToFind.ToHashSet();
        var batches = new Queue<string[]>(requestedIds.Select(id => id.Value).Distinct().Chunk(batchSize));
        while (batches.TryDequeue(out var batch))
        {
            // The caller caches the combined hits, so the searches must not use the query cache themselves.
            var query = NewQuery().Id(batch);
            var findOptions = options.Clone().Cache(false).ReadCache(false).PlainPaging().PageLimit(batchSize)
                .RequireCompleteResults(options.ShouldThrowOnMultiGetErrors());

            int hitsBeforeSearch = hits.Count;
            var response = await FindAsync(query, findOptions).AnyContext();

            // Several indexes or routes can have a document with the same ID. Searching for fewer IDs, instead of reading
            // more pages, stays inside the result window (10,000 by default).
            if (response.HasMore && batch.Length > 1)
            {
                foreach (string[] half in batch.Chunk((batch.Length + 1) / 2))
                    batches.Enqueue(half);

                continue;
            }

            do
            {
                // The search ignores routing, so it can also find documents from other routes.
                foreach (var hit in response.Hits.Where(h => h.Document is not null && MatchesRequestedId(h, requestedIds)))
                    AddFoundHit(hit, hits, itemsToFind);
            } while (await response.NextPageAsync().AnyContext());

            if (hits.Count > hitsBeforeSearch && !HasProjection(searchQuery, searchOptions))
                (searchQuery, searchOptions) = (query, findOptions);
        }

        return (searchQuery, searchOptions);
    }

    private static void AddFoundHit(FindHit<T> hit, List<FindHit<T>> hits, HashSet<Id> itemsToFind)
    {
        hits.Add(hit);

        // A document with routing can also be requested by its ID alone.
        itemsToFind.Remove(new Id(hit.Id!, hit.Routing));
        itemsToFind.Remove(new Id(hit.Id!));
    }

    /// <summary>
    /// A missing index has no documents. When a search of several indexes fails because one is missing, the others weren't searched either.
    /// </summary>
    private bool IsOnlyIndexMissing(ElasticsearchResponse response, IRepositoryQuery query)
    {
        return response.ElasticsearchServerError?.Error?.Type is "index_not_found_exception" && ElasticIndex.GetIndexesByQuery(query).Length is 1;
    }

    private static string GetMultiGetErrorMessage(IReadOnlyCollection<MultiGetError> errors)
    {
        // Every error has already been logged, so keep the message bounded when a whole batch fails.
        const int maxErrors = 10;
        string details = String.Join("; ", errors.Take(maxErrors).Select(e => $"id={e.Id}, index={e.Index}, type={e.Error?.Type}, reason={e.Error?.Reason}"));
        string omitted = errors.Count > maxErrors ? $"; and {errors.Count - maxErrors} more" : String.Empty;
        return $"Error getting {errors.Count} document(s): {details}{omitted}";
    }

    public Task<FindResults<T>> GetAllAsync(CommandOptionsDescriptor<T>? options)
    {
        return GetAllAsync(options?.Configure());
    }

    public virtual Task<FindResults<T>> GetAllAsync(ICommandOptions? options = null)
    {
        return FindAsync(NewQuery(), options);
    }

    public Task<bool> ExistsAsync(Id id, CommandOptionsDescriptor<T>? options)
    {
        return ExistsAsync(id, options?.Configure());
    }

    public virtual async Task<bool> ExistsAsync(Id id, ICommandOptions? options = null)
    {
        if (String.IsNullOrEmpty(id.Value))
            return false;

        options = ConfigureOptions(options?.As<T>());

        if (!HasParent || id.Routing != null)
        {
            if (!SupportsSoftDeletes)
            {
                var request = new ExistsRequest(ElasticIndex.GetIndex(id), id.Value);
                if (id.Routing != null)
                    request.Routing = id.Routing;

                var response = await _client.ExistsAsync(request).AnyContext();
                _logger.LogRequest(response, options.GetQueryLogLevel());

                if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() != 404)
                    throw new DocumentException(response.GetErrorMessage($"Error checking if document {id.Value} exists"), response.OriginalException());

                return response.Exists;
            }

            var getRequest = new GetRequest(ElasticIndex.GetIndex(id), id.Value)
            {
                SourceIncludes = new[] { _isDeletedField!.Value }
            };
            if (id.Routing != null)
                getRequest.Routing = id.Routing;

            var getResponse = await _client.GetAsync<T>(getRequest).AnyContext();
            _logger.LogRequest(getResponse, options.GetQueryLogLevel());

            if (!getResponse.IsValidResponse && getResponse.ApiCallDetails.HttpStatusCode.GetValueOrDefault() != 404)
                throw new DocumentException(getResponse.GetErrorMessage($"Error checking if document {id.Value} exists"), getResponse.OriginalException());

            if (!getResponse.Found)
                return false;

            return ShouldReturnDocument(getResponse.Source, options);
        }

        // Child documents without explicit routing require the Search API to locate the document
        return await ExistsAsync(NewQuery().Id(id), options).AnyContext();
    }

    public Task<CountResult> CountAsync(CommandOptionsDescriptor<T>? options)
    {
        return CountAsync(options?.Configure());
    }

    public virtual async Task<CountResult> CountAsync(ICommandOptions? options = null)
    {
        var result = await CountAsync(NewQuery(), options).AnyContext();
        return result;
    }

    public Task InvalidateCacheAsync(T document)
    {
        return InvalidateCacheAsync(new[] { document });
    }

    public Task InvalidateCacheAsync(IEnumerable<T> documents)
    {
        var docs = documents?.ToList();
        if (docs == null || docs.Any(d => d == null))
            throw new ArgumentNullException(nameof(documents));

        return InvalidateCacheAsync(docs.Select(d => new ModifiedDocument<T>(d, null)).ToList());
    }

    public Task InvalidateCacheAsync(string cacheKey)
    {
        return InvalidateCacheAsync(new[] { cacheKey });
    }

    public Task InvalidateCacheAsync(IEnumerable<string> cacheKeys)
    {
        var keys = cacheKeys?.ToList();
        if (keys == null || keys.Any(k => k == null))
            throw new ArgumentNullException(nameof(cacheKeys));

        if (keys.Count > 0)
            return Cache.RemoveAllAsync(keys);

        return Task.CompletedTask;
    }

    public AsyncEvent<BeforeGetEventArgs<T>> BeforeGet { get; } = new AsyncEvent<BeforeGetEventArgs<T>>();

    protected async Task OnBeforeGetAsync(Ids ids, ICommandOptions options, Type resultType)
    {
        if (BeforeGet is not { HasHandlers: true })
            return;

        await BeforeGet.InvokeAsync(this, new BeforeGetEventArgs<T>(ids, options, this, resultType)).AnyContext();
    }

    public AsyncEvent<BeforeQueryEventArgs<T>> BeforeQuery { get; } = new AsyncEvent<BeforeQueryEventArgs<T>>();

    protected async Task OnBeforeQueryAsync(IRepositoryQuery query, ICommandOptions options, Type resultType)
    {
        if (SupportsSoftDeletes && IsCacheEnabled && options.GetSoftDeleteMode() == SoftDeleteQueryMode.ActiveOnly)
        {
            var deletedIds = await Cache.GetListAsync<string>("deleted").AnyContext();
            if (deletedIds.HasValue)
                query.ExcludedId(deletedIds.Value);
        }

        var systemFilter = query.GetSystemFilter();
        if (systemFilter != null)
            query.MergeFrom(systemFilter.GetQuery());

        if (BeforeQuery == null || !BeforeQuery.HasHandlers)
            return;

        await BeforeQuery.InvokeAsync(this, new BeforeQueryEventArgs<T>(query, options, this, resultType)).AnyContext();
    }

    public AsyncEvent<AfterQueryEventArgs<T>> AfterQuery { get; } = new AsyncEvent<AfterQueryEventArgs<T>>();

    protected async Task OnAfterQueryAsync(IRepositoryQuery query, ICommandOptions options, CountResult result)
    {
        if (AfterQuery is not { HasHandlers: true })
            return;

        await AfterQuery.InvokeAsync(this, new AfterQueryEventArgs<T>(query, options, this, result.GetType(), result)).AnyContext();
    }

    public virtual Task<FindResults<T>> FindAsync(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null)
    {
        return FindAsync(query.Configure(), options?.Configure());
    }

    public Task<FindResults<T>> FindAsync(IRepositoryQuery query, ICommandOptions? options = null)
    {
        return FindAsAsync<T>(query, options);
    }

    public Task<FindResults<TResult>> FindAsAsync<TResult>(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null) where TResult : class, new()
    {
        return FindAsAsync<TResult>(query.Configure(), options?.Configure());
    }

    private enum PagingStrategy { Normal, Snapshot, SearchAfterPointInTime }

    private static PagingStrategy GetPagingStrategy(ICommandOptions options)
    {
        if (options.ShouldUseSearchAfterPagingPointInTime())
            return PagingStrategy.SearchAfterPointInTime;

        if (options.ShouldUseSnapshotPaging())
            return PagingStrategy.Snapshot;

        return PagingStrategy.Normal;
    }

    public virtual async Task<FindResults<TResult>> FindAsAsync<TResult>(IRepositoryQuery query, ICommandOptions? options = null) where TResult : class, new()
    {
        options = ConfigureOptions(options?.As<T>());
        var pagingStrategy = GetPagingStrategy(options);

        await OnBeforeQueryAsync(query, options, typeof(TResult)).AnyContext();

        // don't use caching with paged modes, or the default cache key for partial documents.
        bool usesDefaultCacheKey = options.HasCacheKey() && !HasExplicitCacheKey(options);
        bool allowCaching = IsCacheEnabled && pagingStrategy is PagingStrategy.Normal
            && !(usesDefaultCacheKey && (HasProjection(options) || HasProjection(query)));

        await RefreshForConsistency(query, options).AnyContext();

        string? cacheSuffix = options.HasPageLimit() ? String.Concat(options.GetPage().ToString(), ":", options.GetLimit().ToString()) : null;

        FindResults<TResult>? result;
        if (allowCaching)
        {
            result = await GetCachedQueryResultAsync<FindResults<TResult>>(options!, cacheSuffix: cacheSuffix).AnyContext();
            if (result != null)
            {
                ((IFindResults<TResult>)result).GetNextPageFunc = async previousResults => await GetNextPageFunc(previousResults, query, options!).AnyContext();
                return result;
            }
        }

        if (options.HasAsyncQueryId())
        {
            var queryId = options.GetAsyncQueryId();
            ArgumentException.ThrowIfNullOrEmpty(queryId);

            var response = await _client.AsyncSearch.GetAsync<TResult>(queryId, s =>
            {
                if (options.HasAsyncQueryWaitTime())
                    s.WaitForCompletionTimeout(options.GetAsyncQueryWaitTime());
            }).AnyContext();

            if (options.ShouldAutoDeleteAsyncQuery() && !response.IsRunning)
                await RemoveQueryAsync(queryId).AnyContext();

            _logger.LogRequest(response, options.GetQueryLogLevel());
            if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
                throw new AsyncQueryNotFoundException(queryId);

            result = response.ToFindResults(options, ElasticIndex.Configuration.Serializer, _logger);
        }
        else if (options.HasSnapshotScrollId())
        {
            var scrollRequest = new ScrollRequest(options.GetSnapshotScrollId()!) { Scroll = options.GetSnapshotLifetime() };
            var response = await _client.ScrollAsync<TResult>(scrollRequest).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());
            result = response.ToFindResults(options, ElasticIndex.Configuration.Serializer, _logger);
        }
        else
        {
            var searchDescriptor = await CreateSearchDescriptorAsync(query, options).AnyContext();
            switch (pagingStrategy)
            {
                case PagingStrategy.Snapshot:
                    searchDescriptor.Scroll(options.GetSnapshotLifetime());
                    break;
                case PagingStrategy.SearchAfterPointInTime:
                    await ConfigurePointInTimeAsync(searchDescriptor, query, options).AnyContext();
                    break;
            }

            if (query.ShouldOnlyHaveIds())
                searchDescriptor.Source(false);

            if (options.ShouldUseAsyncQuery())
            {
                SearchRequest searchRequest = searchDescriptor;
                var asyncSearchRequest = searchRequest.ToAsyncSearchSubmitRequest<TResult>();

                if (options.HasAsyncQueryWaitTime())
                    asyncSearchRequest.WaitForCompletionTimeout = options.GetAsyncQueryWaitTime();

                var response = await _client.AsyncSearch.SubmitAsync<TResult>(asyncSearchRequest).AnyContext();
                _logger.LogRequest(response, options.GetQueryLogLevel());
                result = response.ToFindResults(options, ElasticIndex.Configuration.Serializer, _logger);
            }
            else
            {
                var response = await _client.SearchAsync<TResult>(searchDescriptor).AnyContext();
                _logger.LogRequest(response, options.GetQueryLogLevel());
                result = IsOnlyIndexMissing(response, query)
                    ? new FindResults<TResult>()
                    : response.ToFindResults(options, ElasticIndex.Configuration.Serializer, _logger);
            }
        }

        await OnAfterQueryAsync(query, options, result).AnyContext();

        if (pagingStrategy is PagingStrategy.Snapshot && !result.HasMore)
        {
            // clear the scroll
            string? scrollId = result.GetScrollId();
            if (!String.IsNullOrEmpty(scrollId))
            {
                var response = await _client.ClearScrollAsync(s => s.ScrollId(scrollId)).AnyContext();
                _logger.LogRequest(response, options.GetQueryLogLevel());
            }
        }

        if (pagingStrategy is PagingStrategy.SearchAfterPointInTime && !result.HasMore && options.IsRepoOwnedPointInTime())
        {
            bool closed = await ClosePointInTimeAsync(result).AnyContext();
            if (!closed)
                _logger.LogWarning("Failed to close repository-owned point in time after paging completed; it will expire after its keep-alive window");
        }

        if (allowCaching && !result.IsAsyncQueryRunning() && !result.IsAsyncQueryPartial())
            await SetCachedQueryResultAsync(options, result, cacheSuffix: cacheSuffix).AnyContext();

        ((IFindResults<TResult>)result).GetNextPageFunc = previousResults => GetNextPageFunc(previousResults, query, options);

        return result;
    }

    public async Task RemoveQueryAsync(string queryId)
    {
        var response = await _client.AsyncSearch.DeleteAsync(queryId).AnyContext();
        _logger.LogRequest(response);
    }

    private async Task<FindResults<TResult>> GetNextPageFunc<TResult>(FindResults<TResult> previousResults, IRepositoryQuery query, ICommandOptions options) where TResult : class, new()
    {
        ArgumentNullException.ThrowIfNull(previousResults);

        string? scrollId = previousResults.GetScrollId();
        if (!String.IsNullOrEmpty(scrollId))
        {
            var scrollRequest = new ScrollRequest(scrollId) { Scroll = options.GetSnapshotLifetime() };
            var scrollResponse = await _client.ScrollAsync<TResult>(scrollRequest).AnyContext();
            _logger.LogRequest(scrollResponse, options.GetQueryLogLevel());

            var results = scrollResponse.ToFindResults(options, ElasticIndex.Configuration.Serializer, _logger);
            ((IFindResults<TResult>)results).Page = previousResults.Page + 1;

            // clear the scroll
            if (!results.HasMore)
            {
                var clearScrollResponse = await _client.ClearScrollAsync(s => s.ScrollId(scrollId)).AnyContext();
                _logger.LogRequest(clearScrollResponse, options.GetQueryLogLevel());
            }

            return results;
        }

        if (options.ShouldUseSearchAfterPaging())
            options.SearchAfterToken(previousResults.GetSearchAfterToken(), ElasticIndex.Configuration.Serializer);

        if (options.ShouldUseSearchAfterPagingPointInTime())
            options.PointInTimeId(previousResults.GetPointInTimeId());

        options.PageNumber(!options.HasPageNumber() ? 2 : options.GetPage() + 1);
        return await FindAsAsync<TResult>(query, options).AnyContext();
    }

    public Task<FindHit<T>> FindOneAsync(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null)
    {
        return FindOneAsync(query.Configure(), options?.Configure());
    }

    public virtual async Task<FindHit<T>> FindOneAsync(IRepositoryQuery query, ICommandOptions? options = null)
    {
        options = ConfigureOptions(options?.As<T>());
        if (IsCacheEnabled && (options.ShouldUseCache() || options.ShouldReadCache()) && !options.HasCacheKey())
            throw new ArgumentException("Cache key is required when enabling cache.", nameof(options));

        var result = IsCacheEnabled && options.ShouldReadCache() && options.HasCacheKey() && CanAnswerFromCache(options, query) ? await GetCachedFindHit(options).AnyContext() : null;
        if (result != null)
        {
            var cachedHit = result.FirstOrDefault() ?? FindHit<T>.Empty;
            if (cachedHit.Document is null || ShouldReturnDocument(cachedHit.Document, options))
                return cachedHit;
        }

        await OnBeforeQueryAsync(query, options, typeof(T)).AnyContext();

        await RefreshForConsistency(query, options).AnyContext();

        var searchDescriptor = await CreateSearchDescriptorAsync(query, options).AnyContext();
        searchDescriptor.Size(1);
        var response = await _client.SearchAsync<T>(searchDescriptor).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        if (!response.IsValidResponse)
        {
            if (response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
                return FindHit<T>.Empty;

            throw new DocumentException(response.GetErrorMessage("Error while finding document"), response.OriginalException());
        }

        result = response.Hits.Select(h => h.ToFindHit()).ToList();

        if (IsCacheEnabled && options.ShouldUseCache())
            await CacheReadAsync(result, options, query).AnyContext();

        return result.FirstOrDefault() ?? FindHit<T>.Empty;
    }

    public Task<CountResult> CountAsync(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null)
    {
        return CountAsync(query.Configure(), options?.Configure());
    }

    public virtual async Task<CountResult> CountAsync(IRepositoryQuery query, ICommandOptions? options = null)
    {
        options = ConfigureOptions(options?.As<T>());

        CountResult? result;
        if (IsCacheEnabled && options.ShouldReadCache())
        {
            result = await GetCachedQueryResultAsync<CountResult>(options, "count").AnyContext();
            if (result != null)
                return result;
        }

        await OnBeforeQueryAsync(query, options, typeof(T)).AnyContext();

        await RefreshForConsistency(query, options).AnyContext();

        var searchDescriptor = await CreateSearchDescriptorAsync(query, options).AnyContext();
        searchDescriptor.Size(0);

        if (options.HasAsyncQueryId())
        {
            var queryId = options.GetAsyncQueryId();
            ArgumentException.ThrowIfNullOrEmpty(queryId);

            var response = await _client.AsyncSearch.GetAsync<T>(queryId, s =>
            {
                if (options.HasAsyncQueryWaitTime())
                    s.WaitForCompletionTimeout(options.GetAsyncQueryWaitTime());
            }).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());

            if (options.ShouldAutoDeleteAsyncQuery() && !response.IsRunning)
                await RemoveQueryAsync(queryId).AnyContext();

            result = response.ToCountResult(options, ElasticIndex.Configuration.Serializer, _logger);
        }
        else if (options.ShouldUseAsyncQuery())
        {
            SearchRequest searchRequest = searchDescriptor;
            var asyncSearchRequest = searchRequest.ToAsyncSearchSubmitRequest<T>();
            asyncSearchRequest.Size = 0;

            if (options.HasAsyncQueryWaitTime())
                asyncSearchRequest.WaitForCompletionTimeout = options.GetAsyncQueryWaitTime();

            var response = await _client.AsyncSearch.SubmitAsync<T>(asyncSearchRequest).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());
            result = response.ToCountResult(options, ElasticIndex.Configuration.Serializer, _logger);
        }
        else
        {
            var response = await _client.SearchAsync<T>(searchDescriptor).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());
            result = response.ToCountResult(options, ElasticIndex.Configuration.Serializer, _logger);
        }

        await OnAfterQueryAsync(query, options, result).AnyContext();

        if (IsCacheEnabled && options.ShouldUseCache() && !result.IsAsyncQueryRunning() && !result.IsAsyncQueryPartial())
            await SetCachedQueryResultAsync(options, result, "count").AnyContext();

        return result;
    }

    public Task<bool> ExistsAsync(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null)
    {
        return ExistsAsync(query.Configure(), options?.Configure());
    }

    public virtual async Task<bool> ExistsAsync(IRepositoryQuery query, ICommandOptions? options = null)
    {
        if (!HasIdentity)
            throw new NotSupportedException("ExistsAsync requires the model type to implement IIdentity.");

        options = ConfigureOptions(options?.As<T>());
        await OnBeforeQueryAsync(query, options, typeof(T)).AnyContext();

        await RefreshForConsistency(query, options).AnyContext();

        var searchDescriptor = (await CreateSearchDescriptorAsync(query, options).AnyContext()).Size(0);
        searchDescriptor.DocvalueFields(new FieldAndFormat[] { new() { Field = _idField!.Value } });
        var response = await _client.SearchAsync<T>(searchDescriptor).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        if (!response.IsValidResponse)
        {
            if (response.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
                return false;

            throw new DocumentException(response.GetErrorMessage("Error checking if document exists"), response.OriginalException());
        }

        return response.Total > 0;
    }

    protected virtual IRepositoryQuery<T> NewQuery()
    {
        return new RepositoryQuery<T>();
    }

    protected virtual IRepositoryQuery ConfigureQuery(IRepositoryQuery<T> query)
    {
        if (query is null)
            query = new RepositoryQuery<T>();

        if (_defaultExcludes.Count > 0 && query.GetExcludes().Count is 0)
            query.Exclude(_defaultExcludes.Select(e => (Field)e.Value));

        return query;
    }

    protected virtual Task InvalidateCacheByQueryAsync(IRepositoryQuery<T> query)
    {
        return InvalidateCacheAsync(query.GetIds());
    }

    /// <summary>
    /// Registers a field to be excluded by default from Elasticsearch <c>_source</c> filtering.
    /// Default excludes are applied only when no explicit excludes are set on the query;
    /// setting any explicit exclude on a query will cause all default excludes to be skipped.
    /// </summary>
    protected void AddDefaultExclude(string field)
    {
        _defaultExcludes.Add(new Lazy<Field>(() => field));
    }

    /// <inheritdoc cref="AddDefaultExclude(string)"/>
    protected void AddDefaultExclude(Lazy<string> field)
    {
        _defaultExcludes.Add(new Lazy<Field>(() => field.Value));
    }

    /// <inheritdoc cref="AddDefaultExclude(string)"/>
    protected void AddDefaultExclude(Expression<Func<T, object?>> objectPath)
    {
        _defaultExcludes.Add(new Lazy<Field>(() => InferPropertyName(objectPath)));
    }

    /// <inheritdoc cref="AddDefaultExclude(string)"/>
    protected void AddDefaultExclude(params Expression<Func<T, object?>>[] objectPaths)
    {
        _defaultExcludes.AddRange(objectPaths.Select(o => new Lazy<Field>(() => InferPropertyName(o))));
    }

    /// <summary>
    /// Registers a field that must always be present in Elasticsearch <c>_source</c> filtering results
    /// when any field restrictions (<c>.Include()</c>, <c>.Exclude()</c>,
    /// <c>.IncludeMask()</c>, or <c>.ExcludeMask()</c>) are active. When no restrictions exist, the full
    /// <c>_source</c> is returned and required fields have no effect.
    /// When includes are present, required fields are added to the include set. When only excludes
    /// are present, required fields are removed from the exclude set to preserve
    /// "return everything except X" semantics.
    /// </summary>
    protected void AddRequiredField(string field)
    {
        _requiredFields.Add(new Lazy<Field>(() => field));
    }

    /// <inheritdoc cref="AddRequiredField(string)"/>
    protected void AddRequiredField(Lazy<string> field)
    {
        _requiredFields.Add(new Lazy<Field>(() => field.Value));
    }

    /// <inheritdoc cref="AddRequiredField(string)"/>
    protected void AddRequiredField(Expression<Func<T, object?>> objectPath)
    {
        _requiredFields.Add(new Lazy<Field>(() => InferPropertyName(objectPath)));
    }

    /// <inheritdoc cref="AddRequiredField(string)"/>
    protected void AddRequiredField(params Expression<Func<T, object?>>[] objectPaths)
    {
        _requiredFields.AddRange(objectPaths.Select(o => new Lazy<Field>(() => InferPropertyName(o))));
    }

    public bool IsCacheEnabled { get; private set; } = false;
    private static readonly ScopedCacheClient _nullScopedCacheClient = new(new NullCacheClient(), null);
    protected ScopedCacheClient Cache => _scopedCacheClient ?? _nullScopedCacheClient;

    /// <summary>
    /// Sets the cache client used by this repository, replacing any previously configured cache.
    /// This is useful for injecting a specific cache client (e.g., a keyed DI service) in derived repositories.
    /// </summary>
    /// <param name="cache">The cache client to use, or <c>null</c> to disable caching.</param>
    protected void SetCacheClient(ICacheClient cache)
    {
        IsCacheEnabled = cache != null && cache is not NullCacheClient;
        _scopedCacheClient = new ScopedCacheClient(cache ?? new NullCacheClient(), EntityTypeName);
    }

    /// <summary>
    /// Disables caching for this repository by replacing the cache client with a <see cref="NullCacheClient"/>.
    /// </summary>
    protected void DisableCache()
    {
        IsCacheEnabled = false;
        _scopedCacheClient = new ScopedCacheClient(new NullCacheClient(), EntityTypeName);
    }

    protected virtual Task InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<T>> documents, ChangeType? changeType = null)
    {
        var keysToRemove = new HashSet<string>();

        if (IsCacheEnabled && HasIdentity && changeType != ChangeType.Added)
        {
            foreach (var document in documents)
            {
                keysToRemove.Add(((IIdentity)document.Value).Id);
                if (document.Original is { } original && ((IIdentity)original).Id is { } originalId)
                    keysToRemove.Add(originalId);
            }
        }

        if (keysToRemove.Count > 0)
            return Cache.RemoveAllAsync(keysToRemove);

        return Task.CompletedTask;
    }

    protected virtual Task<SearchRequestDescriptor<T>> CreateSearchDescriptorAsync(IRepositoryQuery query, ICommandOptions options)
    {
        return ConfigureSearchDescriptorAsync(new SearchRequestDescriptor<T>(), query, options);
    }

    private async Task ConfigurePointInTimeAsync(SearchRequestDescriptor<T> search, IRepositoryQuery query, ICommandOptions options)
    {
        string? pointInTimeId = options.GetPointInTimeId();
        if (String.IsNullOrEmpty(pointInTimeId))
        {
            // The repository opened this point-in-time, so it owns its lifecycle and must auto-close it once paging completes.
            // A caller-supplied point-in-time id is owned by the caller and is never auto-closed.
            pointInTimeId = await OpenPointInTimeAsync(query, options).AnyContext();
            options.RepoOwnedPointInTime();
        }

        search.Pit(new PointInTimeReference(pointInTimeId) { KeepAlive = options.GetSnapshotLifetime().ToElasticDuration() });
    }

    private async Task<string> OpenPointInTimeAsync(IRepositoryQuery query, ICommandOptions options)
    {
        string[] indices = ElasticIndex.GetIndexesByQuery(query);
        Indices index = indices?.Length > 0 ? Indices.Parse(String.Join(",", indices)) : Indices.All;

        var response = await _client.OpenPointInTimeAsync(index, p => p
            .IgnoreUnavailable(true)
            .KeepAlive(options.GetSnapshotLifetime().ToElasticDuration())).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        if (!response.IsValidResponse)
            throw new DocumentException(response.GetErrorMessage("Error while opening point in time"), response.OriginalException());

        if (String.IsNullOrEmpty(response.Id))
            throw new DocumentException("Elasticsearch returned an empty point in time id");

        return response.Id;
    }

    public Task<bool> ClosePointInTimeAsync(IHaveData? results)
    {
        return ClosePointInTimeAsync(results?.GetPointInTimeId());
    }

    public async Task<bool> ClosePointInTimeAsync(string? pointInTimeId)
    {
        if (String.IsNullOrEmpty(pointInTimeId))
            return false;

        var response = await _client.ClosePointInTimeAsync(p => p.Id(pointInTimeId)).AnyContext();
        _logger.LogRequest(response);

        return response.IsValidResponse && response.Succeeded;
    }

    protected virtual async Task<SearchRequestDescriptor<T>> ConfigureSearchDescriptorAsync(SearchRequestDescriptor<T> search, IRepositoryQuery query, ICommandOptions options)
    {
        query = ConfigureQuery(query.As<T>()).Unwrap();
        string[] indices = ElasticIndex.GetIndexesByQuery(query);
        // A point-in-time pins the target index set at the moment it was opened, so the request must not also set
        // Indices(...) or IgnoreUnavailable() - doing so conflicts with the pinned context.
        bool usePit = options.ShouldUseSearchAfterPagingPointInTime();
        if (indices?.Length > 0 && !usePit)
            search.Indices(String.Join(",", indices));
        if (HasVersion)
            search.SeqNoPrimaryTerm(HasVersion);

        if (options.HasQueryTimeout())
        {
            var timeout = options.GetQueryTimeout();
            search.Timeout(timeout.ToElasticDuration());
        }

        if (options.ShouldRequireCompleteResults())
            search.AllowPartialSearchResults(false);
        else if (!usePit)
            search.IgnoreUnavailable();
        search.TrackTotalHits(new TrackHits(options.ShouldTrackTotalHits()));

        await ElasticIndex.QueryBuilder.ConfigureSearchAsync(query, options, search).AnyContext();

        return search;
    }

    protected virtual ICommandOptions<T> ConfigureOptions(ICommandOptions<T>? options)
    {
        options ??= new CommandOptions<T>();

        options.TimeProvider(ElasticIndex.Configuration.TimeProvider ?? TimeProvider.System);
        options.ElasticIndex(ElasticIndex);
        options.SupportsSoftDeletes(SupportsSoftDeletes);
        options.DocumentType(typeof(T));
        options.DefaultCacheExpiresIn(DefaultCacheExpiration);
        options.DefaultPageLimit(DefaultPageLimit);
        options.MaxPageLimit(MaxPageLimit);
        options.DefaultQueryLogLevel(DefaultQueryLogLevel);

        if (_requiredFields.Count > 0)
            options.RequiredFields(_requiredFields.Select(f => f.Value));

        return options;
    }

    protected virtual void ConfigureGetRequest(GetRequest request, ICommandOptions options)
    {
        var (resolvedIncludes, resolvedExcludes) = GetResolvedIncludesAndExcludes(options);

        if (resolvedIncludes.Length > 0 && resolvedExcludes.Length > 0)
        {
            request.SourceIncludes = resolvedIncludes;
            request.SourceExcludes = resolvedExcludes;
        }
        else if (resolvedIncludes.Length > 0)
        {
            request.SourceIncludes = resolvedIncludes;
        }
        else if (resolvedExcludes.Length > 0)
        {
            request.SourceExcludes = resolvedExcludes;
        }
    }

    protected virtual void ConfigureMultiGetRequest(MultiGetRequestDescriptor request, ICommandOptions options)
    {
        var (resolvedIncludes, resolvedExcludes) = GetResolvedIncludesAndExcludes(options);

        if (resolvedIncludes.Length > 0 && resolvedExcludes.Length > 0)
        {
            request.SourceIncludes(resolvedIncludes);
            request.SourceExcludes(resolvedExcludes);
        }
        else if (resolvedIncludes.Length > 0)
        {
            request.SourceIncludes(resolvedIncludes);
        }
        else if (resolvedExcludes.Length > 0)
        {
            request.SourceExcludes(resolvedExcludes);
        }
    }

    protected (Field[] Includes, Field[] Excludes) GetResolvedIncludesAndExcludes(ICommandOptions options)
    {
        return GetResolvedIncludesAndExcludes(null, options);
    }

    protected (Field[] Includes, Field[] Excludes) GetResolvedIncludesAndExcludes(IRepositoryQuery? query, ICommandOptions options)
    {
        var includes = new HashSet<Field>();
        if (query is not null)
            includes.AddRange(query.GetIncludes());
        includes.AddRange(options.GetIncludes());

        string? optionIncludeMask = options.GetIncludeMask();
        if (!String.IsNullOrEmpty(optionIncludeMask))
            includes.AddRange(FieldIncludeParser.ParseFieldPaths(optionIncludeMask).Select(f => (Field)f));

        var excludes = new HashSet<Field>();
        if (query is not null)
            excludes.AddRange(query.GetExcludes());
        excludes.AddRange(options.GetExcludes());

        string? optionExcludeMask = options.GetExcludeMask();
        if (!String.IsNullOrEmpty(optionExcludeMask))
            excludes.AddRange(FieldIncludeParser.ParseFieldPaths(optionExcludeMask).Select(f => (Field)f));

        if (_defaultExcludes.Count > 0 && excludes.Count is 0)
            excludes.AddRange(_defaultExcludes.Select(f => f.Value));

        bool hasFieldRestrictions = includes.Count > 0 || excludes.Count > 0;

        var requiredFields = hasFieldRestrictions ? options.GetRequiredFields() : [];
        if (requiredFields.Count > 0 && includes.Count > 0)
            includes.AddRange(requiredFields);

        var resolvedIncludes = ElasticIndex.MappingResolver.GetResolvedFields(includes).ToArray();
        var resolvedExcludes = ElasticIndex.MappingResolver.GetResolvedFields(excludes)
            .Where(f => !resolvedIncludes.Contains(f))
            .ToArray();

        if (requiredFields.Count > 0 && resolvedIncludes.Length is 0)
        {
            var resolvedRequiredFields = ElasticIndex.MappingResolver.GetResolvedFields(requiredFields);
            resolvedExcludes = resolvedExcludes.Where(f => !resolvedRequiredFields.Contains(f)).ToArray();
        }

        return (resolvedIncludes, resolvedExcludes);
    }

    protected bool ShouldReturnDocument([NotNullWhen(true)] T? document, ICommandOptions options)
    {
        if (document is null)
            return false;

        if (!SupportsSoftDeletes)
            return true;

        var mode = options.GetSoftDeleteMode();
        bool isDeleted = ((ISupportSoftDeletes)document).IsDeleted;

        return mode switch
        {
            SoftDeleteQueryMode.All => true,
            SoftDeleteQueryMode.DeletedOnly => isDeleted,
            _ => !isDeleted
        };
    }

    /// <summary>
    /// Forces a refresh on all indices targeted by the query, making any pending writes
    /// immediately visible to search operations. Only executes when consistency is non-Eventual.
    /// </summary>
    /// <remarks>
    /// This method is critical for two scenarios:
    /// <list type="number">
    ///   <item><description>Cross-process reads: ensures writes from other processes (which may have used
    ///   Eventual consistency) are visible to the current read operation.</description></item>
    ///   <item><description>Batch pagination: when <c>BatchProcessAsAsync</c> uses search_after pagination
    ///   with inner writes downgraded to Eventual, this refresh between pages prevents reprocessing
    ///   of already-handled documents.</description></item>
    /// </list>
    /// <para><strong>Override contract:</strong> Implementations must preserve the no-op behavior when
    /// consistency is <see cref="Consistency.Eventual"/>. Suppressing the refresh for non-Eventual modes
    /// will break batch pagination correctness (infinite loops or double-processing).</para>
    /// </remarks>
    protected virtual async Task RefreshForConsistency(IRepositoryQuery query, ICommandOptions options)
    {
        if (options.GetConsistency(DefaultConsistency) is Consistency.Eventual)
            return;

        string[] indices = ElasticIndex.GetIndexesByQuery(query);
        var response = await _client.Indices.RefreshAsync(indices).AnyContext();
        if (response.IsValidResponse)
            _logger.LogRequest(response);
        else
            _logger.LogErrorRequest(response, "Failed to refresh indices for immediate consistency");
    }

    protected async Task<TResult?> GetCachedQueryResultAsync<TResult>(ICommandOptions options, string? cachePrefix = null, string? cacheSuffix = null)
    {
        if (IsCacheEnabled && (options.ShouldUseCache() || options.ShouldReadCache()) && !options.HasCacheKey())
            throw new ArgumentException("Cache key is required when enabling cache.", nameof(options));

        if (!IsCacheEnabled || !options.ShouldReadCache() || !options.HasCacheKey())
            return default;

        string cacheKey = cachePrefix is not null ? $"{cachePrefix}:{options.GetCacheKey()}" : options.GetCacheKey()!;
        if (!String.IsNullOrEmpty(cacheSuffix))
            cacheKey = $"{cacheKey}:{cacheSuffix}";

        var cacheValue = await Cache.GetAsync<TResult>(cacheKey).AnyContext();
        var result = cacheValue.HasValue ? cacheValue.Value : default;
        _logger.LogTrace("Cache {HitOrMiss}: type={EntityType} key={CacheKey}", (cacheValue.HasValue ? "hit" : "miss"), EntityTypeName, cacheKey);

        return result;
    }

    protected async Task SetCachedQueryResultAsync<TResult>(ICommandOptions options, TResult result, string? cachePrefix = null, string? cacheSuffix = null)
    {
        if (!IsCacheEnabled || result == null || !options.ShouldUseCache())
            return;

        if (!options.HasCacheKey())
            throw new ArgumentException("Cache key is required when enabling cache.", nameof(options));

        string cacheKey = cachePrefix is not null ? $"{cachePrefix}:{options.GetCacheKey()}" : options.GetCacheKey()!;
        if (!String.IsNullOrEmpty(cacheSuffix))
            cacheKey = $"{cacheKey}:{cacheSuffix}";

        await Cache.SetAsync(cacheKey, result, options.GetExpiresIn()).AnyContext();
        _logger.LogTrace("Set cache: type={EntityType} key={CacheKey}", EntityTypeName, cacheKey);
    }

    protected async Task<ICollection<FindHit<T>>?> GetCachedFindHit(ICommandOptions options)
    {
        string cacheKey = options.GetCacheKey()!;
        try
        {
            var cacheKeyHits = await Cache.GetAsync<ICollection<FindHit<T>>>(cacheKey).AnyContext();

            var result = cacheKeyHits.HasValue && !cacheKeyHits.IsNull ? cacheKeyHits.Value : null;

            _logger.LogTrace("Cache {HitOrMiss}: type={EntityType} key={CacheKey}", (result != null ? "hit" : "miss"), EntityTypeName, cacheKey);

            return result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error getting cached find hit: type={EntityType} key={CacheKey}", EntityTypeName, cacheKey);

            return null;
        }
    }

    protected async Task<FindHit<T>?> GetCachedFindHit(Id id, string? cacheKey = null)
    {
        cacheKey ??= id.Value;
        try
        {
            var cacheKeyHits = await Cache.GetAsync<ICollection<FindHit<T>>>(cacheKey).AnyContext();

            var result = cacheKeyHits.HasValue && !cacheKeyHits.IsNull
                ? cacheKeyHits.Value.FirstOrDefault(v => v?.Document != null && MatchesRequestedId(v, id))
                : null;

            _logger.LogTrace("Cache {HitOrMiss}: type={EntityType} key={CacheKey}", (result != null ? "hit" : "miss"), EntityTypeName, cacheKey);
            return result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error getting cached find hit: type={EntityType} key={CacheKey}", EntityTypeName, cacheKey);

            return null;
        }
    }

    protected async Task<ICollection<FindHit<T>>> GetCachedFindHit(ICollection<Id> ids, string? cacheKey = null)
    {
        var idList = ids.Select(id => id.Value).ToList();
        var requestedIds = ids.ToHashSet();
        IEnumerable<FindHit<T>> result;

        try
        {
            if (String.IsNullOrEmpty(cacheKey))
            {
                var cacheHitsById = await Cache.GetAllAsync<ICollection<FindHit<T>>>(idList).AnyContext();
                result = cacheHitsById
                    .Where(kvp => kvp.Value.HasValue && !kvp.Value.IsNull)
                    .SelectMany(kvp => kvp.Value.Value)
                    .Where(v => v is not null && v.Document is not null && MatchesRequestedId(v, requestedIds));
            }
            else
            {
                var cacheKeyHits = await Cache.GetAsync<ICollection<FindHit<T>>>(cacheKey).AnyContext();
                result = cacheKeyHits.HasValue && !cacheKeyHits.IsNull
                    ? cacheKeyHits.Value.Where(v => v is not null && v.Document is not null && MatchesRequestedId(v, requestedIds))
                    : Enumerable.Empty<FindHit<T>>();
            }

            // Note: the distinct by is an extra safety check just in case we ever get into a weird state.
            var distinctResults = result.DistinctBy(v => (v.Id, v.Routing)).ToList();

            if (_logger.IsEnabled(Microsoft.Extensions.Logging.LogLevel.Trace))
                _logger.LogTrace("Cache {HitOrMiss}: type={EntityType} key={CacheKey}", (distinctResults.Count > 0 ? "hit" : "miss"), EntityTypeName, cacheKey ?? String.Join(", ", idList));

            return distinctResults;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error getting cached find hit: type={EntityType} key={CacheKey}", EntityTypeName, cacheKey ?? String.Join(", ", idList));

            return Enumerable.Empty<FindHit<T>>().ToList();
        }
    }

    /// <summary>
    /// The ID cache key does not include routing, so a routed ID only matches a hit that was stored under that route.
    /// </summary>
    private static bool MatchesRequestedId(FindHit<T> hit, Id requestedId)
    {
        return String.Equals(hit.Id, requestedId.Value) && (requestedId.Routing is null || String.Equals(hit.Routing, requestedId.Routing));
    }

    /// <inheritdoc cref="MatchesRequestedId(FindHit{T}, Id)"/>
    private static bool MatchesRequestedId(FindHit<T> hit, HashSet<Id> requestedIds)
    {
        return hit.Id is not null && (requestedIds.Contains(new Id(hit.Id)) || (hit.Routing is not null && requestedIds.Contains(new Id(hit.Id, hit.Routing))));
    }

    /// <summary>
    /// Caches what a read returned. Partial documents and documents read from a cache key only go under the cache key of the read and never reach
    /// <see cref="AddDocumentsToCacheAsync(ICollection{FindHit{T}}, ICommandOptions, bool)"/>, because overrides add keys that later reads expect to hold complete documents.
    /// Eventually consistent search hits do reach it, marked as a dirty read.
    /// </summary>
    /// <param name="findHits">The hits to cache.</param>
    /// <param name="options">The options of the read.</param>
    /// <param name="searchQuery">The search that found the hits, or <c>null</c> for a real-time read.</param>
    /// <param name="searchOptions">The options of that search if it had its own. A <see cref="BeforeQuery"/> handler can add a projection to them.</param>
    /// <param name="hasHitsFromKey">Whether some hits came from the cache key of the read, which writes don't invalidate.</param>
    private Task CacheReadAsync(ICollection<FindHit<T>> findHits, ICommandOptions options, IRepositoryQuery? searchQuery = null, ICommandOptions? searchOptions = null, bool hasHitsFromKey = false)
    {
        bool isPartial = HasProjection(options) || HasProjection(searchQuery, searchOptions);
        if (!isPartial && !hasHitsFromKey)
        {
            bool isDirtyRead = searchQuery is not null && options.GetConsistency(DefaultConsistency) is Consistency.Eventual;
            return AddDocumentsToCacheAsync(findHits, options, isDirtyRead);
        }

        // here a complete result includes hits from the cache key, so there is one
        bool canUseKey = !isPartial || HasExplicitCacheKey(options);
        return canUseKey ? Cache.SetAsync(options.GetCacheKey()!, findHits, options.GetExpiresIn()) : Task.CompletedTask;
    }

    /// <summary>
    /// Cached documents may not have the repository's default excludes, so they can't answer a projected read that returns those fields.
    /// </summary>
    private bool CanAnswerFromCache(ICommandOptions options, IRepositoryQuery? query = null)
    {
        if (_defaultExcludes.Count is 0 || HasExplicitCacheKey(options))
            return true;

        if (HasProjection(query))
            return false;

        if (!HasProjection(options))
            return true;

        var (_, excludes) = GetResolvedIncludesAndExcludes(options);
        return ElasticIndex.MappingResolver.GetResolvedFields(_defaultExcludes.Select(e => e.Value).ToArray()).All(excludes.Contains);
    }

    /// <summary>
    /// The repository's default cache key also answers reads without a projection, so it doesn't count as explicit.
    /// </summary>
    private static bool HasExplicitCacheKey(ICommandOptions options)
    {
        return options.HasCacheKey() && !String.Equals(options.GetCacheKey(), options.GetDefaultCacheKey());
    }

    private static bool HasProjection(ICommandOptions options)
    {
        return options.GetIncludes().Count > 0 || options.GetExcludes().Count > 0
            || !String.IsNullOrEmpty(options.GetIncludeMask()) || !String.IsNullOrEmpty(options.GetExcludeMask());
    }

    private bool HasProjection(IRepositoryQuery? query, ICommandOptions? options)
    {
        return HasProjection(query) || (options is not null && HasProjection(options));
    }

    private bool HasProjection(IRepositoryQuery? query)
    {
        // running a search adds the default excludes to its query, and reads by ID leave out the same fields
        return query is not null && (query.GetIncludes().Count > 0 || query.GetExcludes().Any(field => !IsDefaultExclude(field))
            || !String.IsNullOrEmpty(query.GetIncludeMask()) || !String.IsNullOrEmpty(query.GetExcludeMask()) || query.ShouldOnlyHaveIds());
    }

    private bool IsDefaultExclude(Field field)
    {
        return _defaultExcludes.Any(e => e.Value.Equals(field));
    }

    protected FindHit<T> ToFindHit(T document)
    {
        string? version = HasVersion ? ((IVersioned)document)?.Version : null;
        string? routing = GetParentIdFunc?.Invoke(document!);
        var idDocument = document as IIdentity;
        return new FindHit<T>(idDocument?.Id, document!, 0, version, routing);
    }

    protected Task AddDocumentsToCacheAsync(T document, ICommandOptions options, bool isDirtyRead)
    {
        return AddDocumentsToCacheAsync(new[] { document }, options, isDirtyRead);
    }

    protected Task AddDocumentsToCacheAsync(ICollection<T> documents, ICommandOptions options, bool isDirtyRead)
    {
        return AddDocumentsToCacheAsync(documents.Select(ToFindHit).ToList(), options, isDirtyRead);
    }

    protected Task AddDocumentsToCacheAsync(FindHit<T> findHit, ICommandOptions options, bool isDirtyRead)
    {
        return AddDocumentsToCacheAsync(new[] { findHit }, options, isDirtyRead);
    }

    protected virtual async Task AddDocumentsToCacheAsync(ICollection<FindHit<T>> findHits, ICommandOptions options, bool isDirtyRead)
    {
        if (options.HasCacheKey())
            await Cache.SetAsync(options.GetCacheKey()!, findHits, options.GetExpiresIn()).AnyContext();

        // don't add dirty read documents by id as they may be out of sync due to eventual consistency
        // derived repositories can call this directly with projected options, so check for partial documents here too
        if (isDirtyRead || HasProjection(options))
            return;

        var findHitsById = findHits
            .Where(hit => hit?.Id != null)
            .GroupBy(hit => hit.Id!)
            .ToDictionary(g => g.Key, g => (ICollection<FindHit<T>>)g.ToList());

        if (findHitsById.Count == 0)
            return;

        await Cache.SetAllAsync(findHitsById, options.GetExpiresIn()).AnyContext();

        _logger.LogTrace("Add documents to cache: type={EntityType} ids={Ids}", EntityTypeName, String.Join(", ", findHits.Select(h => h?.Id)));
    }

    protected Task AddDocumentsToCacheWithKeyAsync(IDictionary<string, T> documents, TimeSpan expiresIn)
    {
        return Cache.SetAllAsync(documents.ToDictionary(kvp => kvp.Key, kvp => (ICollection<FindHit<T>>)new List<FindHit<T>> { ToFindHit(kvp.Value) }), expiresIn);
    }

    protected Task AddDocumentsToCacheWithKeyAsync(IDictionary<string, FindHit<T>> findHits, TimeSpan expiresIn)
    {
        return Cache.SetAllAsync(findHits.ToDictionary(kvp => kvp.Key, kvp => (ICollection<FindHit<T>>)new List<FindHit<T>> { kvp.Value }), expiresIn);
    }

    protected Task AddDocumentsToCacheWithKeyAsync(string cacheKey, T document, TimeSpan expiresIn)
    {
        return AddDocumentsToCacheWithKeyAsync(cacheKey, ToFindHit(document), expiresIn);
    }

    protected Task AddDocumentsToCacheWithKeyAsync(string cacheKey, FindHit<T> findHit, TimeSpan expiresIn)
    {
        return Cache.SetAsync<ICollection<FindHit<T>>>(cacheKey, new[] { findHit }, expiresIn);
    }

    public virtual void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _disposedCancellationTokenSource.Cancel();
        _disposedCancellationTokenSource.Dispose();
    }
}
