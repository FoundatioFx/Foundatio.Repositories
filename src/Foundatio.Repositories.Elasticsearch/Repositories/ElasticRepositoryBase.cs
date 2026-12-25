using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Linq.Expressions;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Bulk;
using Elastic.Clients.Elasticsearch.Core.MGet;
using Elastic.Transport;
using Elastic.Transport.Extensions;
using Foundatio.Messaging;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Foundatio.Repositories.Utility;
using Foundatio.Resilience;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Tasks = Elastic.Clients.Elasticsearch.Tasks;

namespace Foundatio.Repositories.Elasticsearch;

public abstract class ElasticRepositoryBase<T> : ElasticReadOnlyRepositoryBase<T>, ISearchableRepository<T> where T : class, IIdentity, new()
{
    /// <summary>No retry starts later than this after the first request, because Elasticsearch can hold a request for a minute before it rejects it.</summary>
    private static readonly TimeSpan _maxWriteRetryTime = TimeSpan.FromSeconds(30);
    private const int MaxReportedIds = 10;

    protected readonly IMessagePublisher? _messagePublisher;

    protected ElasticRepositoryBase(IIndex index) : base(index)
    {
        _messagePublisher = index.Configuration.MessageBus;
        NotificationsEnabled = _messagePublisher != null;

        if (_idField is not null)
            AddRequiredField(_idField);

        if (HasCreatedDate)
            AddRequiredField(e => ((IHaveCreatedDate)e).CreatedUtc);

        if (HasDates && _updatedUtcField is not null)
            AddRequiredField(_updatedUtcField);

        if (HasCustomFields)
        {
            AddDefaultExclude("Idx");
            DocumentsChanging.AddHandler(OnCustomFieldsDocumentsChanging);
            BeforeQuery.AddHandler(OnCustomFieldsBeforeQuery);
        }
    }

    /// <summary>
    /// Gets whether this repository supports automatic date tracking for patch operations.
    /// When <c>true</c>, <see cref="SetDocumentDates"/>, <see cref="GetUpdatedUtcFieldPath"/>, and
    /// the <see cref="ApplyDateTracking(ScriptPatch)"/> overloads are active.
    /// Override to <c>true</c> for custom date field scenarios (e.g., nested metadata dates).
    /// </summary>
    protected virtual bool HasDateTracking => HasDates;
    protected string? DefaultPipeline { get; set; } = null;
    protected bool AutoCreateCustomFields { get; set; } = false;

    public Task<T> AddAsync(T document, CommandOptionsDescriptor<T>? options)
    {
        return AddAsync(document, options?.Configure());
    }

    public async Task<T> AddAsync(T document, ICommandOptions? options = null)
    {
        if (document == null)
            throw new ArgumentNullException(nameof(document));

        await AddAsync([document], options).AnyContext();
        return document;
    }

    public Task AddAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options)
    {
        return AddAsync(documents, options?.Configure());
    }

    public virtual async Task AddAsync(IEnumerable<T> documents, ICommandOptions? options = null)
    {
        var docs = documents?.ToList();
        if (docs == null || docs.Any(d => d == null))
            throw new ArgumentNullException(nameof(documents));

        if (docs.Count == 0)
            return;

        options = ConfigureOptions(options?.As<T>());

        await OnDocumentsAddingAsync(docs, options).AnyContext();

        if (options.ShouldValidate())
            foreach (var doc in docs)
                await ValidateAndThrowAsync(doc).AnyContext();

        var results = await IndexDocumentsAsync(docs, true, options).AnyContext();

        await InvalidateFailedWritesAsync(docs, results).AnyContext();

        ExceptionDispatchInfo? handlerError = null;
        var successDocs = GetSuccessfulDocuments(docs, results);
        if (successDocs.Count > 0)
        {
            handlerError = await RunHandlersAsync(async () =>
            {
                await OnDocumentsAddedAsync(successDocs, options).AnyContext();
                if (IsCacheEnabled && options.ShouldUseCache())
                    await AddDocumentsToCacheAsync(successDocs, options, false).AnyContext();
            }).AnyContext();
        }

        ThrowForFailedWrites(docs, results, "adding", handlerError, isCreateOperation: true);
    }

    protected virtual Task ValidateAndThrowAsync(T document) { return Task.CompletedTask; }

    public Task<T> SaveAsync(T document, CommandOptionsDescriptor<T>? options)
    {
        return SaveAsync(document, options?.Configure());
    }

    public async Task<T> SaveAsync(T document, ICommandOptions? options = null)
    {
        if (document == null)
            throw new ArgumentNullException(nameof(document));

        await SaveAsync(new[] { document }, options).AnyContext();
        return document;
    }

    public Task SaveAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options)
    {
        return SaveAsync(documents, options?.Configure());
    }

    public virtual async Task SaveAsync(IEnumerable<T> documents, ICommandOptions? options = null)
    {
        var docs = documents?.ToList();
        if (docs == null || docs.Any(d => d == null))
            throw new ArgumentNullException(nameof(documents));

        if (docs.Count == 0)
            return;

        var ids = new Ids(docs.Where(d => !String.IsNullOrEmpty(d.Id)).Select(d => new Id(d.Id, GetParentIdFunc?.Invoke(d))));
        if (ids.Count < docs.Count)
            throw new ArgumentException("Id must be set when calling Save.");

        options = ConfigureOptions(options?.As<T>());

        var originalDocuments = await GetOriginalDocumentsAsync(ids, options).AnyContext();
        await OnDocumentsSavingAsync(docs, originalDocuments, options).AnyContext();

        if (options.ShouldValidate())
            foreach (var doc in docs)
                await ValidateAndThrowAsync(doc).AnyContext();

        var results = await IndexDocumentsAsync(docs, false, options).AnyContext();

        await InvalidateFailedWritesAsync(docs, results, originalDocuments).AnyContext();

        ExceptionDispatchInfo? handlerError = null;
        var successDocs = GetSuccessfulDocuments(docs, results);
        if (successDocs.Count > 0)
        {
            var successOriginals = originalDocuments;
            if (successDocs.Count < docs.Count && originalDocuments.Count > 0)
            {
                var successIds = successDocs.Select(d => d.Id).ToHashSet();
                successOriginals = originalDocuments.Where(o => successIds.Contains(o.Id)).ToList();
            }

            handlerError = await RunHandlersAsync(async () =>
            {
                await OnDocumentsSavedAsync(successDocs, successOriginals, options).AnyContext();
                if (IsCacheEnabled && options.ShouldUseCache())
                    await AddDocumentsToCacheAsync(successDocs, options, false).AnyContext();
            }).AnyContext();
        }

        ThrowForFailedWrites(docs, results, "saving", handlerError);
    }

    public Task<bool> PatchAsync(Id id, IPatchOperation operation, CommandOptionsDescriptor<T>? options)
    {
        return PatchAsync(id, operation, options?.Configure());
    }

    public virtual async Task<bool> PatchAsync(Id id, IPatchOperation operation, ICommandOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(id.Value, nameof(id));
        ArgumentNullException.ThrowIfNull(operation);

        if (IsEmptyPatch(operation))
            return false;

        options = ConfigureOptions(options?.As<T>());
        operation = PreparePatch(operation);

        var (targets, results) = await PatchWhereStoredAsync([id], options, ensureIndexes: true,
            async pending => [await PatchOneAsync(pending[0], operation, options).AnyContext()]).AnyContext();
        ThrowForFailedPatches(targets, results);

        if (results[0].IsNoop)
            return false;

        if (operation is ActionPatch<T>)
        {
            var document = targets[0].Document!;
            await OnDocumentsChangedAsync(ChangeType.Saved, [document], options).AnyContext();

            if (options.ShouldNotify())
                await PublishChangeTypeMessageAsync(ChangeType.Saved, document).AnyContext();

            return true;
        }

        // The other patches invalidate by ID, because scripts and partial documents are applied by Elasticsearch.
        // TODO: Single-doc JsonPatch could use the patched document for document-based invalidation.
        if (IsCacheEnabled)
            await InvalidateCacheAsync(id.Value).AnyContext();

        await OnDocumentsChangedAsync(ChangeType.Saved, EmptyList, options).AnyContext();

        if (options.ShouldNotify())
            await PublishChangeTypeMessageAsync(ChangeType.Saved, id.Value).AnyContext();

        return true;
    }

    public Task<long> PatchAsync(Ids ids, IPatchOperation operation, CommandOptionsDescriptor<T>? options)
    {
        return PatchAsync(ids, operation, options?.Configure());
    }

    public virtual async Task<long> PatchAsync(Ids ids, IPatchOperation operation, ICommandOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(ids);
        ArgumentNullException.ThrowIfNull(operation);

        if (ids.Count is 0 || IsEmptyPatch(operation))
            return 0;

        if (ids.Any(id => String.IsNullOrEmpty(id.Value)))
            throw new ArgumentException("IDs can't be null or empty.", nameof(ids));

        options = ConfigureOptions(options?.As<T>());

        if (ids.Count is 1)
            return await PatchAsync(ids[0], operation, options).AnyContext() ? 1 : 0;

        operation = PreparePatch(operation);

        Task<WriteResult[]> PatchTargetsAsync(IReadOnlyList<PatchTarget> pending) => PatchBatchesAsync(pending, operation, options);
        var (targets, results) = operation is JsonPatch or ActionPatch<T>
            ? await PatchWhereFoundAsync(ids.ToHashSet(), options, PatchTargetsAsync).AnyContext()
            : await PatchWhereStoredAsync(ids.ToHashSet(), options, ensureIndexes: UsesUpdateApi(operation), PatchTargetsAsync).AnyContext();
        ThrowForFailedPatches(targets, results);

        return results.Count(r => !r.IsNoop);
    }

    /// <summary>A document to patch by ID, and the index or alias to read it from and write it to.</summary>
    private sealed record PatchTarget(Id Id, string Index)
    {
        /// <summary>The patched document. Null when Elasticsearch applies the patch.</summary>
        public T? Document { get; set; }
    }

    private static bool IsEmptyPatch(IPatchOperation operation)
    {
        return operation is JsonPatch { Patch: null or { Operations: null or { Count: 0 } } }
            or ActionPatch<T> { Actions: null or { Count: 0 } };
    }

    private IPatchOperation PreparePatch(IPatchOperation operation)
    {
        return operation switch
        {
            ScriptPatch script => ApplyDateTracking(script),
            PartialPatch partial => ApplyDateTracking(partial),
            JsonPatch or ActionPatch<T> => operation,
            _ => throw new ArgumentException("Unknown operation type", nameof(operation))
        };
    }

    /// <summary>The Update API applies scripts and partial documents itself, but it doesn't run a pipeline.</summary>
    private bool UsesUpdateApi(IPatchOperation operation)
    {
        return operation is ScriptPatch or PartialPatch && String.IsNullOrEmpty(DefaultPipeline);
    }

    /// <summary>
    /// Patches each document in the index its ID implies, then searches for the ones that aren't there: a child can be patched
    /// without its routing, and the date in an ID doesn't have to match the time-based index its document is in.
    /// Returns one target and one result per ID.
    /// </summary>
    private async Task<(IReadOnlyList<PatchTarget> Targets, WriteResult[] Results)> PatchWhereStoredAsync(HashSet<Id> ids, ICommandOptions options, bool ensureIndexes, Func<IReadOnlyList<PatchTarget>, Task<WriteResult[]>> patchAsync)
    {
        var targets = new List<PatchTarget>(ids.Count);
        var missingIds = new HashSet<Id>();
        foreach (var id in ids)
        {
            string? index = HasParent && id.Routing is null ? null : await GetPatchIndexAsync(id, ensureIndexes).AnyContext();
            if (index is not null)
                targets.Add(new PatchTarget(id, index));
            else
                missingIds.Add(id);
        }

        var results = targets.Count > 0 ? await patchAsync(targets).AnyContext() : [];
        if (!HasParent && !ElasticIndex.HasMultipleIndexes)
            return (targets, results);

        missingIds.UnionWith(targets.Where((_, i) => results[i].Status is WriteStatus.NotFound).Select(t => t.Id));
        if (missingIds.Count is 0)
            return (targets, results);

        var located = await LocateDocumentsAsync(missingIds, ids, options.Clone().IncludeSoftDeletes()).AnyContext();

        // Without its routing, a child that was just added is only found after a refresh.
        if (HasParent && missingIds.Any(id => id.Routing is null))
            located.AddRange(await LocateDocumentsAsync(missingIds, ids, options.Clone().IncludeSoftDeletes().ImmediateConsistency()).AnyContext());

        var locatedResults = located.Count > 0 ? await patchAsync(located).AnyContext() : [];

        var allTargets = targets.Where((_, i) => results[i].Status is not WriteStatus.NotFound)
            .Concat(located)
            .Concat(missingIds.Select(id => new PatchTarget(id, ElasticIndex.Name)))
            .ToList();
        var allResults = results.Where(r => r.Status is not WriteStatus.NotFound)
            .Concat(locatedResults)
            .Concat(missingIds.Select(_ => new WriteResult(WriteStatus.NotFound)))
            .ToArray();

        return (allTargets, allResults);
    }

    /// <summary>
    /// Patches only the documents that a query finds, so every filter of the repository applies, for example one that hides the
    /// documents of other tenants. Soft-deleted documents are skipped unless the options include them. Returns one target and one result per ID.
    /// </summary>
    private async Task<(IReadOnlyList<PatchTarget> Targets, WriteResult[] Results)> PatchWhereFoundAsync(HashSet<Id> ids, ICommandOptions options, Func<IReadOnlyList<PatchTarget>, Task<WriteResult[]>> patchAsync)
    {
        var missingIds = new HashSet<Id>(ids);
        var targets = await LocateDocumentsAsync(missingIds, ids, options).AnyContext();

        // A document that was just added is only found after a refresh.
        if (missingIds.Count > 0)
            targets.AddRange(await LocateDocumentsAsync(missingIds, ids, options.Clone().ImmediateConsistency()).AnyContext());

        var skipped = missingIds.Count > 0 && SupportsSoftDeletes && options.GetSoftDeleteMode() is not SoftDeleteQueryMode.All
            ? await LocateDocumentsAsync(missingIds, ids, options.Clone().IncludeSoftDeletes()).AnyContext()
            : [];

        var results = targets.Count > 0 ? await patchAsync(targets).AnyContext() : [];

        var allTargets = targets
            .Concat(skipped)
            .Concat(missingIds.Select(id => new PatchTarget(id, ElasticIndex.Name)))
            .ToList();
        var allResults = results
            .Concat(skipped.Select(_ => new WriteResult(WriteStatus.Succeeded) { IsNoop = true }))
            .Concat(missingIds.Select(_ => new WriteResult(WriteStatus.NotFound)))
            .ToArray();

        return (allTargets, allResults);
    }

    private async Task<string?> GetPatchIndexAsync(Id id, bool ensureIndex)
    {
        try
        {
            // An update sent to a missing index makes Elasticsearch create it without our mappings, under the name of our alias.
            if (ensureIndex)
                await ElasticIndex.EnsureIndexAsync(id).AnyContext();

            return ElasticIndex.GetIndex(id);
        }
        catch (ArgumentException) when (ElasticIndex.HasMultipleIndexes)
        {
            // The ID has no date in it, or the date is older than the index keeps.
            return null;
        }
    }

    /// <summary>Searches for the documents and removes the IDs it finds from <paramref name="missingIds"/>.</summary>
    private async Task<List<PatchTarget>> LocateDocumentsAsync(HashSet<Id> missingIds, HashSet<Id> requestedIds, ICommandOptions options)
    {
        var targets = new List<PatchTarget>(missingIds.Count);
        var query = NewQuery().Id(missingIds.Select(id => id.Value)).Include(_idField!.Value);
        var findOptions = options.Clone().Cache(false).ReadCache(false).SearchAfterPaging().PageLimit(1000);
        var response = await FindAsync(query, findOptions).AnyContext();
        do
        {
            foreach (var hit in response.Hits)
            {
                var storedId = new Id(hit.Id!, hit.Routing);
                bool isMissing = missingIds.Remove(storedId);
                bool isMissingWithoutRouting = missingIds.Remove(new Id(hit.Id!));

                // The same document can also be requested with its routing, and that request already patched it.
                if (isMissing || (isMissingWithoutRouting && !requestedIds.Contains(storedId)))
                    targets.Add(new PatchTarget(storedId, hit.GetIndex()!));
            }
        } while (await response.NextPageAsync().AnyContext());

        return targets;
    }

    private async Task<WriteResult> PatchOneAsync(PatchTarget target, IPatchOperation operation, ICommandOptions options)
    {
        if (UsesUpdateApi(operation) || operation is ScriptPatch)
        {
            var results = await WriteWithRetriesAsync([target], "patching", options.GetRetryCount(),
                pending => SendPatchAsync(pending, operation, options, isBulk: false), retryConflicts: !UsesUpdateApi(operation)).AnyContext();
            return results[0];
        }

        WriteResult result = default;
        await GetPatchPolicy(options).ExecuteAsync(async ct =>
        {
            var results = await SendPatchAsync([target], operation, options, isBulk: false, ct).AnyContext();
            result = results[0];

            // Only throw what is worth another attempt. The caller reports the rest.
            if (result.Status is WriteStatus.Conflict or WriteStatus.Rejected or WriteStatus.Blocked or WriteStatus.Failed)
                ThrowForFailedPatches([target], results);
        }).AnyContext();

        return result;
    }

    private async Task<WriteResult[]> PatchBatchesAsync(IReadOnlyList<PatchTarget> targets, IPatchOperation operation, ICommandOptions options)
    {
        bool usesUpdateApi = UsesUpdateApi(operation);
        int batchSize = operation switch
        {
            _ when usesUpdateApi => targets.Count,
            ScriptPatch => 1,
            _ => options.HasPageLimit() ? options.GetLimit() : 500
        };

        var results = new List<WriteResult>(targets.Count);
        foreach (var batch in targets.Chunk(batchSize))
        {
            var batchResults = await WriteWithRetriesAsync(batch, "patching", options.GetRetryCount(), async pending =>
            {
                var pendingResults = await SendPatchAsync(pending, operation, options, isBulk: true).AnyContext();

                // Report each attempt, so an exception in a later one doesn't hide what is already written.
                await OnDocumentsPatchedAsync(pending.Where((_, i) => pendingResults[i] is { Status: WriteStatus.Succeeded, IsNoop: false }).ToList(), options).AnyContext();
                return pendingResults;
            }, retryConflicts: !usesUpdateApi).AnyContext();
            results.AddRange(batchResults);

            // Elasticsearch is still overloaded, and each of the other batches would wait just as long.
            int rejected = Array.FindIndex(batchResults, r => r.Status is WriteStatus.Rejected);
            if (rejected >= 0)
            {
                results.AddRange(Enumerable.Repeat(batchResults[rejected], targets.Count - results.Count));
                break;
            }
        }

        return results.ToArray();
    }

    private async Task OnDocumentsPatchedAsync(IReadOnlyCollection<PatchTarget> targets, ICommandOptions options)
    {
        if (targets.Count is 0)
            return;

        await InvalidatePatchedDocumentsAsync(targets).AnyContext();
        await OnDocumentsChangedAsync(ChangeType.Saved, EmptyList, options).AnyContext();

        var ids = targets.Select(t => t.Id.Value).Distinct().ToList();
        if (options.ShouldNotify())
            await Task.WhenAll(ids.Select(id => PublishChangeTypeMessageAsync(ChangeType.Saved, id, delay: NotificationDeliveryDelay))).AnyContext();

        try
        {
            options.GetUpdatedIdsCallback()?.Invoke(ids);
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error calling updated ids callback: {Message}", ex.Message);
        }
    }

    private async Task InvalidatePatchedDocumentsAsync(IReadOnlyCollection<PatchTarget> targets)
    {
        if (!IsCacheEnabled || targets.Count is 0)
            return;

        // TODO: Invalidate by documents instead of IDs to support custom cache invalidation overrides for ScriptPatch and PartialPatch.
        var documents = targets.Select(t => t.Document).OfType<T>().ToList();
        if (documents.Count > 0)
            await InvalidateCacheAsync(documents).AnyContext();

        await InvalidateCacheByQueryAsync(NewQuery().Id(targets.Select(t => t.Id.Value).Distinct())).AnyContext();
    }

    private async Task InvalidateFailedPatchesAsync(IReadOnlyCollection<PatchTarget> targets)
    {
        try
        {
            await InvalidatePatchedDocumentsAsync(targets).AnyContext();
        }
        catch (Exception ex)
        {
            // The caller has to see why the patch failed.
            _logger.LogError(ex, "Error removing {FailedCount} {EntityType} documents from the cache after a failed patch: {Message}", targets.Count, EntityTypeName, ex.Message);
        }
    }

    /// <summary>Makes one attempt to patch the documents. Returns one result per document, in order.</summary>
    private async Task<WriteResult[]> SendPatchAsync(IReadOnlyList<PatchTarget> targets, IPatchOperation operation, ICommandOptions options, bool isBulk, CancellationToken cancellationToken = default)
    {
        WriteResult[] results;
        if (UsesUpdateApi(operation))
            results = await UpdateDocumentsAsync(targets, operation, options).AnyContext();
        else if (operation is ScriptPatch script)
            results = [await UpdateDocumentByQueryAsync(targets.Single(), script, options).AnyContext()];
        else
            results = await ReadPatchAndIndexAsync(targets, operation, options, isBulk, cancellationToken).AnyContext();

        await InvalidateFailedPatchesAsync(targets.Where((_, i) => results[i].IsStoredDocumentUnknown).ToList()).AnyContext();
        return results;
    }

    private async Task<WriteResult[]> UpdateDocumentsAsync(IReadOnlyList<PatchTarget> targets, IPatchOperation operation, ICommandOptions options)
    {
        var response = await _client.BulkAsync(b =>
        {
            b.Refresh(options.GetRefreshMode(DefaultConsistency));
            foreach (var target in targets)
            {
                // ScriptPatch: noop detection requires the script to explicitly set ctx.op = 'none'.
                // Simply reassigning the same value is treated as a modification by Elasticsearch.
                if (operation is ScriptPatch scriptOperation)
                    b.Update<T>(u =>
                    {
                        u.Id(target.Id.Value)
                          .Index(target.Index)
                          .Script(s => s.Source(scriptOperation.Script).Params(scriptOperation.Params))
                          .RetriesOnConflict(options.GetRetryCount());

                        if (target.Id.Routing != null)
                            u.Routing(target.Id.Routing);
                    });
                // PartialPatch: Elasticsearch's detect_noop (enabled by default) reports noop when no
                // field values change. However, ApplyDateTracking injects UpdatedUtc for IHaveDates
                // models, which typically prevents noop detection since the timestamp always changes.
                else if (operation is PartialPatch partialOperation)
                    b.Update<T, object>(u =>
                    {
                        u.Id(target.Id.Value)
                            .Index(target.Index)
                            .Doc(partialOperation.Document)
                            .RetriesOnConflict(options.GetRetryCount());

                        if (target.Id.Routing != null)
                            u.Routing(target.Id.Routing);
                    });
            }
        }).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        return WriteResult.From(response, targets.Count);
    }

    /// <summary>Update by query is the only way to run both a script and a pipeline.</summary>
    private async Task<WriteResult> UpdateDocumentByQueryAsync(PatchTarget target, ScriptPatch script, ICommandOptions options)
    {
        var request = new UpdateByQueryRequest(target.Index)
        {
            Query = new Elastic.Clients.Elasticsearch.QueryDsl.IdsQuery
            {
                Values = new Elastic.Clients.Elasticsearch.Ids(new[] { new Elastic.Clients.Elasticsearch.Id(target.Id.Value) })
            },
            Conflicts = Conflicts.Proceed,
            Script = new Script { Source = script.Script, Params = script.Params },
            Pipeline = DefaultPipeline,
            Refresh = options.GetRefreshMode(DefaultConsistency) != Refresh.False,
            WaitForCompletion = true
        };
        if (target.Id.Routing != null)
            request.Routing = new Elastic.Clients.Elasticsearch.Routing(target.Id.Routing);

        var response = await _client.UpdateByQueryAsync(request).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        // It finds the document by searching, so it can miss one that was just added.
        if (response.IsValidResponse && response.Total is null or 0)
        {
            await RefreshPatchIndexAsync(target, options).AnyContext();
            response = await _client.UpdateByQueryAsync(request).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());
        }

        // Each ID is its own request, so don't wait for a timeout per ID when Elasticsearch doesn't answer.
        if (response.ApiCallDetails.HttpStatusCode is null)
        {
            await InvalidateFailedPatchesAsync([target]).AnyContext();
            throw new DocumentException(response.GetErrorMessage($"Error patching document {target.Index}/{target.Id.Value}"), response.OriginalException());
        }

        // The next attempt has to find the version that caused the conflict.
        var result = WriteResult.From(response);
        if (result.Status is WriteStatus.Conflict)
            await RefreshPatchIndexAsync(target, options).AnyContext();

        return result;
    }

    private async Task RefreshPatchIndexAsync(PatchTarget target, ICommandOptions options)
    {
        var response = await _client.Indices.RefreshAsync(target.Index).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());
    }

    /// <summary>
    /// Reads the current documents, patches them in memory and writes them back. Reads by ID, because a search can return an
    /// older document or only some of its fields, and those would be written back.
    /// </summary>
    private async Task<WriteResult[]> ReadPatchAndIndexAsync(IReadOnlyList<PatchTarget> targets, IPatchOperation operation, ICommandOptions options, bool isBulk, CancellationToken cancellationToken)
    {
        var getRequest = new MultiGetRequest
        {
            Docs = targets.Select(t => new MultiGetOperation(t.Id.Value) { Index = t.Index, Routing = t.Id.Routing is null ? null : new Elastic.Clients.Elasticsearch.Routing(t.Id.Routing) }).ToList()
        };
        var getResponse = await _client.MultiGetAsync<T>(getRequest, cancellationToken).AnyContext();
        _logger.LogRequest(getResponse, options.GetQueryLogLevel());

        if (WriteResult.GetFailure(getResponse, getResponse.Docs?.Count, targets.Count) is { } failure)
            return Enumerable.Repeat(failure, targets.Count).ToArray();

        var results = new WriteResult[targets.Count];
        var operations = new List<IBulkOperation>(targets.Count);
        var positions = new List<int>(targets.Count);
        int position = 0;
        foreach (var item in getResponse.Docs!)
        {
            results[position] = PatchStoredDocument(item, targets[position], operation, options, isBulk, out var indexOperation);
            if (indexOperation is not null)
            {
                operations.Add(indexOperation);
                positions.Add(position);
            }

            position++;
        }

        if (operations.Count is 0)
            return results;

        var response = await _client.BulkAsync(new BulkRequest { Operations = operations, Refresh = options.GetRefreshMode(DefaultConsistency) }, cancellationToken).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        var writeResults = WriteResult.From(response, operations.Count);
        for (int i = 0; i < writeResults.Length; i++)
        {
            results[positions[i]] = writeResults[i];
            SetVersionIfWritten(targets[positions[i]].Document!, writeResults[i]);
        }

        return results;
    }

    /// <summary>Patches one document in memory. When there is nothing to write, there is no operation and the result says why.</summary>
    private WriteResult PatchStoredDocument(MultiGetResponseItem<T> item, PatchTarget target, IPatchOperation operation, ICommandOptions options, bool isBulk, out BulkIndexOperation<T>? indexOperation)
    {
        indexOperation = null;
        if (item.Value1 is not { Found: true } stored)
            return WriteResult.FromReadError(item.Value2?.Error);

        if (stored.Source is null)
            return new WriteResult(WriteStatus.Failed, "Elasticsearch returned no source");

        var version = stored.GetElasticVersion();
        bool shouldCheckVersion = HasVersion && !options.ShouldSkipVersionCheck();

        // A read by ID returns no version at all from an index with sequence numbers disabled.
        if (shouldCheckVersion && (version.IsEmpty || !CanCheckVersion(version)))
            return new WriteResult(WriteStatus.VersioningNotSupported, "The index has sequence numbers disabled. Use SkipVersionCheck() to patch without a version check.");

        if (stored.Source is IVersioned versionedDocument)
            versionedDocument.Version = version;

        // Several IDs select documents like a query does, which leaves out soft deleted documents by default.
        bool isSelected = !isBulk || operation is PartialPatch || ShouldReturnDocument(stored.Source, options);
        target.Document = isSelected ? ApplyPatch(stored.Source, operation, isBulk) : null;
        if (target.Document is null)
            return new WriteResult(WriteStatus.Succeeded) { IsNoop = true };

        indexOperation = new BulkIndexOperation<T>(target.Document) { Id = target.Id.Value, Index = target.Index, Pipeline = DefaultPipeline };
        if ((stored.Routing ?? target.Id.Routing) is { } routing)
            indexOperation.Routing = routing;

        if (shouldCheckVersion)
        {
            indexOperation.IfSequenceNumber = version.SequenceNumber;
            indexOperation.IfPrimaryTerm = version.PrimaryTerm;
        }

        return default;
    }

    /// <summary>Returns the patched document, or null when an action patch didn't change it.</summary>
    private T? ApplyPatch(T document, IPatchOperation operation, bool isBulk)
    {
        if (operation is not ActionPatch<T> actionPatch)
            return ApplyJsonPatch(document, operation, isBulk);

        bool modified = false;
        foreach (var action in actionPatch.Actions)
            modified |= action?.Invoke(document) ?? false;

        if (!modified)
            return null;

        if (HasDateTracking)
            SetDocumentDates(document, ElasticIndex.Configuration.TimeProvider);

        return document;
    }

    /// <summary>Applies a json or partial patch. These don't compare field values, so a write always occurs.</summary>
    private T ApplyJsonPatch(T document, IPatchOperation operation, bool isBulk)
    {
        var serializer = _client.ElasticsearchClientSettings.SourceSerializer;
        var target = JsonNode.Parse(serializer.SerializeToString(document));
        if (target is null)
            throw new DocumentException("Document JSON parsed to null; cannot apply the patch.");

        if (operation is JsonPatch jsonPatch)
        {
            new JsonPatcher().Patch(ref target, jsonPatch.Patch);
            if (target is null)
                throw new DocumentException("JSON patch produced a null document.");

            if (!isBulk)
                ApplyDateTracking(target);
        }
        else if (target is JsonObject source && JsonNode.Parse(serializer.SerializeToString(((PartialPatch)operation).Document)) is JsonObject partial)
        {
            foreach (var property in partial)
                source[property.Key] = property.Value?.DeepClone();
        }

        using var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(target.ToJsonString()));
        var patched = serializer.Deserialize<T>(stream);

        if (operation is JsonPatch && isBulk && HasDateTracking)
            SetDocumentDates(patched, ElasticIndex.Configuration.TimeProvider);

        return patched;
    }

    private void ThrowForFailedPatches(IReadOnlyList<PatchTarget> targets, WriteResult[] results)
    {
        if (results.Max(r => r.Status) is WriteStatus.NotFound)
        {
            var ids = targets.Where((_, i) => results[i].Status is WriteStatus.NotFound).Select(t => t.Id.Value).ToList();
            throw new DocumentNotFoundException(String.Join(", ", ids.Take(MaxReportedIds)) + (ids.Count > MaxReportedIds ? ", ..." : ""));
        }

        ThrowForFailedWrites(targets, results, "patching", t => (t.Id.Value, t.Index, (t.Document as IVersioned)?.Version));
    }

    private IResiliencePolicy GetPatchPolicy(ICommandOptions options)
    {
        if (!options.HasRetryCount())
            return _resiliencePolicy;

        if (_resiliencePolicy is ResiliencePolicy resiliencePolicy)
            return resiliencePolicy.Clone(GetMaxAttempts(options));

        _logger.LogWarning("Unable to override resilience policy max attempts");
        return _resiliencePolicy;
    }

    /// <summary>Counts the first attempt, which Retry(n) doesn't.</summary>
    private static int GetMaxAttempts(ICommandOptions options) => Math.Min(options.GetRetryCount(), Int32.MaxValue - 1) + 1;

    public Task RemoveAsync(Id id, CommandOptionsDescriptor<T>? options)
    {
        return RemoveAsync(id, options?.Configure());
    }

    public Task RemoveAsync(Id id, ICommandOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(id.Value, nameof(id));

        return RemoveAsync((Ids)id, options);
    }

    public Task RemoveAsync(Ids ids, CommandOptionsDescriptor<T>? options)
    {
        return RemoveAsync(ids, options?.Configure());
    }

    public async Task RemoveAsync(Ids ids, ICommandOptions? options = null)
    {
        if (ids == null)
            throw new ArgumentNullException(nameof(ids));

        // The caller has no version to check, and the document read here can come from a stale cache entry.
        options = ConfigureOptions(options?.As<T>()).Clone().SkipVersionCheck();
        if (IsCacheEnabled)
            options = options.ReadCache();

        // TODO: If not OriginalsEnabled then just delete by id
        // TODO: Delete by id using GetIndexById and id.Routing if its a child doc
        var documents = await GetByIdsAsync(ids, options).AnyContext();
        if (documents == null)
            return;

        await RemoveAsync(documents, options).AnyContext();
    }

    public Task RemoveAsync(T document, CommandOptionsDescriptor<T>? options)
    {
        return RemoveAsync(document, options?.Configure());
    }

    public virtual Task RemoveAsync(T document, ICommandOptions? options = null)
    {
        if (document == null)
            throw new ArgumentNullException(nameof(document));

        return RemoveAsync(new[] { document }, options);
    }

    public Task RemoveAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options)
    {
        return RemoveAsync(documents, options?.Configure());
    }

    public virtual async Task RemoveAsync(IEnumerable<T> documents, ICommandOptions? options = null)
    {
        var docs = documents?.ToList();
        if (docs == null || docs.Any(d => d == null))
            throw new ArgumentNullException(nameof(documents));

        if (docs.Count == 0)
            return;

        if (ElasticIndex.HasMultipleIndexes)
        {
            foreach (var documentGroup in docs.GroupBy(ElasticIndex.GetIndex))
                await ElasticIndex.EnsureIndexAsync(documentGroup.First()).AnyContext();
        }
        else
        {
            await ElasticIndex.EnsureIndexAsync(null).AnyContext();
        }

        options = ConfigureOptions(options?.As<T>());
        if (IsCacheEnabled && options.HasCacheKey())
            throw new ArgumentException("Cache key can't be set when calling RemoveAsync");

        await OnDocumentsRemovingAsync(docs, options).AnyContext();

        var results = await WriteWithRetriesAsync(docs, "removing", options.GetRetryCount(),
            pending => SendWriteAsync(pending.Count, () => DeleteDocumentsAsync(pending, options)),
            hasVersionCheck: d => GetVersionToRemove(d, options) is not null).AnyContext();

        await InvalidateFailedWritesAsync(docs, results).AnyContext();

        ExceptionDispatchInfo? handlerError = null;
        var removedDocs = GetSuccessfulDocuments(docs, results);
        if (removedDocs.Count > 0)
            handlerError = await RunHandlersAsync(() => OnDocumentsRemovedAsync(removedDocs, options)).AnyContext();

        ThrowForFailedWrites(docs, results, "removing", handlerError);
    }

    private async Task<WriteResult[]> DeleteDocumentsAsync(IReadOnlyList<T> documents, ICommandOptions options)
    {
        WriteResult[] results;
        if (documents.Count is 1)
        {
            var document = documents[0];
            var request = new DeleteRequest(ElasticIndex.GetIndex(document), document.Id)
            {
                Refresh = options.GetRefreshMode(DefaultConsistency)
            };

            if (GetParentIdFunc is not null)
                request.Routing = GetParentIdFunc(document);

            if (GetVersionToRemove(document, options) is { } version)
            {
                request.IfPrimaryTerm = version.PrimaryTerm;
                request.IfSeqNo = version.SequenceNumber;
            }

            var response = await _client.DeleteAsync(request).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());

            results = [response.ApiCallDetails.HttpStatusCode is 404 ? new WriteResult(WriteStatus.Succeeded) : WriteResult.From(response)];
        }
        else
        {
            var response = await _client.BulkAsync(bulk =>
            {
                bulk.Refresh(options.GetRefreshMode(DefaultConsistency));
                foreach (var doc in documents)
                    bulk.Delete<T>(d =>
                    {
                        d.Id(doc.Id).Index(ElasticIndex.GetIndex(doc));

                        if (GetParentIdFunc is not null)
                            d.Routing(GetParentIdFunc(doc));

                        if (GetVersionToRemove(doc, options) is { } version)
                        {
                            d.IfPrimaryTerm(version.PrimaryTerm);
                            d.IfSequenceNumber(version.SequenceNumber);
                        }
                    });
            }).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());

            results = WriteResult.From(response, documents.Count);
        }

        // Removing a document that is already gone is not an error, with or without a version check.
        for (int i = 0; i < results.Length; i++)
        {
            if (results[i].IsMissingDocument)
                results[i] = new WriteResult(WriteStatus.Succeeded);
        }

        return results;
    }

    public Task<long> RemoveAllAsync(CommandOptionsDescriptor<T>? options)
    {
        return RemoveAllAsync(options?.Configure());
    }

    public virtual async Task<long> RemoveAllAsync(ICommandOptions? options = null)
    {
        long count = await RemoveAllAsync(NewQuery(), options).AnyContext();

        if (IsCacheEnabled && count > 0)
            await Cache.RemoveAllAsync().AnyContext();

        return count;
    }

    public Task<long> PatchAllAsync(RepositoryQueryDescriptor<T> query, IPatchOperation operation, CommandOptionsDescriptor<T>? options = null)
    {
        return PatchAllAsync(query.Configure(), operation, options?.Configure());
    }

    /// <summary>
    /// Patches all documents matching the query. Script and partial patches use Elasticsearch's
    /// update-by-query when caching is disabled; otherwise they fall back to batch processing.
    /// JsonPatch and ActionPatch always use batch processing with conflict retry.
    /// </summary>
    /// <remarks>
    /// <para>When using ScriptPatch or PartialPatch with update-by-query, version conflicts are
    /// silently skipped (Conflicts.Proceed). The returned count reflects only successfully patched
    /// documents. Conflicting documents are not retried.</para>
    /// <para>For guaranteed delivery to individual documents, use
    /// <see cref="PatchAsync(Id, IPatchOperation, ICommandOptions?)"/> which uses RetriesOnConflict.</para>
    /// </remarks>
    public virtual async Task<long> PatchAllAsync(IRepositoryQuery query, IPatchOperation operation, ICommandOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(operation);

        if (operation is JsonPatch { Patch: null or { Operations: null or { Count: 0 } } })
            return 0;

        if (operation is ActionPatch<T> { Actions: null or { Count: 0 } })
            return 0;

        if (!ElasticIndex.HasMultipleIndexes)
            await ElasticIndex.EnsureIndexAsync(null).AnyContext();

        options = ConfigureOptions(options?.As<T>());

        if (operation is ScriptPatch scriptPatchOp)
            operation = ApplyDateTracking(scriptPatchOp);
        else if (operation is PartialPatch partialPatchOp)
            operation = ApplyDateTracking(partialPatchOp);

        long affectedRecords = 0;
        bool notifiedPerBatch = false;
        if (operation is JsonPatch jsonOperation)
        {
            var patcher = new JsonPatcher();
            long modifiedRecords = 0;

            await BatchProcessAsync(query, async results =>
            {
                var processedDocs = new Dictionary<string, T>(results.Hits.Count);
                var bulkResult = await _client.BulkAsync(b =>
                {
                    b.Refresh(Refresh.False);
                    foreach (var h in results.Hits)
                    {
                        // Using System.Text.Json.Nodes.JsonNode since Elastic.Clients.Elasticsearch uses System.Text.Json exclusively
                        var json = _client.ElasticsearchClientSettings.SourceSerializer.SerializeToString(h.Document);
                        JsonNode? target = JsonNode.Parse(json);
                        if (target is null)
                            throw new DocumentException("Document JSON parsed to null; cannot apply JSON patch.");

                        patcher.Patch(ref target, jsonOperation.Patch);
                        if (target is null)
                            throw new DocumentException("JSON patch produced a null document.");

                        using var docStream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(target.ToJsonString()));
                        var doc = _client.ElasticsearchClientSettings.SourceSerializer.Deserialize<T>(docStream);

                        if (HasDateTracking)
                            SetDocumentDates(doc, ElasticIndex.Configuration.TimeProvider);

                        if (h.Id is null || doc is null)
                            throw new DocumentException("Bulk JSON patch requires hit Id and deserialized document.");

                        processedDocs[h.Id] = doc;
                        var elasticVersion = h.GetElasticVersion();

                        b.Index(doc, i =>
                        {
                            i.Id(h.Id!)
                             .Index(h.GetIndex()!);
                            if (h.Routing is not null)
                                i.Routing(h.Routing);
                            if (DefaultPipeline is not null)
                                i.Pipeline(DefaultPipeline);

                            if (HasVersion)
                            {
                                i.IfPrimaryTerm(elasticVersion.PrimaryTerm);
                                i.IfSequenceNumber(elasticVersion.SequenceNumber);
                            }
                        });
                    }
                }).AnyContext();

                var retriedIds = new List<string>();
                if (bulkResult.IsValidResponse)
                {
                    _logger.LogRequest(bulkResult, options.GetQueryLogLevel());
                }
                else
                {
                    var retryResult = await HandleBulkPatchErrorsAsync(bulkResult, results, "JsonPatch", operation, options).AnyContext();
                    modifiedRecords += retryResult.Count;
                    retriedIds = retryResult.Ids;
                }

                var successfulIds = new HashSet<string>(bulkResult.Items?.Where(i => i.IsValid).Select(i => i.Id!) ?? []);
                var modifiedDocuments = successfulIds.Select(id => processedDocs.GetValueOrDefault(id)).Where(d => d is not null).Select(d => d!).ToList();
                modifiedRecords += modifiedDocuments.Count;

                if (modifiedDocuments.Count > 0 || retriedIds.Count > 0)
                {
                    var batchIds = successfulIds.Concat(retriedIds).ToList();
                    notifiedPerBatch = true;

                    if (IsCacheEnabled)
                        await InvalidateCacheAsync(modifiedDocuments).AnyContext();

                    // Notify only for bulk-successful IDs; retriedIds already notified by PatchAsync in HandleBulkPatchErrorsAsync.
                    if (successfulIds.Count > 0)
                        await SendNotificationsAsync(ChangeType.Saved, successfulIds.ToList(), options).AnyContext();

                    try
                    {
                        options.GetUpdatedIdsCallback()?.Invoke(batchIds);
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error calling updated ids callback: {Message}", ex.Message);
                    }
                }

                return true;
            }, options.Clone()).AnyContext();

            affectedRecords += modifiedRecords;
        }
        else if (operation is ActionPatch<T> actionOperation)
        {
            long modifiedRecords = 0;
            await BatchProcessAsync(query, async results =>
            {
                var modifiedHits = new List<FindHit<T>>(results.Hits.Count);
                foreach (var h in results.Hits)
                {
                    if (h.Document is null)
                        continue;

                    bool actionModified = false;
                    foreach (var action in actionOperation.Actions)
                        actionModified |= action?.Invoke(h.Document) ?? false;

                    if (!actionModified)
                        continue;

                    if (HasDateTracking)
                        SetDocumentDates(h.Document, ElasticIndex.Configuration.TimeProvider);

                    modifiedHits.Add(h);
                }

                if (modifiedHits.Count is 0)
                    return true;

                var bulkResult = await _client.BulkAsync(b =>
                {
                    b.Refresh(Refresh.False);
                    foreach (var h in modifiedHits)
                    {
                        var elasticVersion = h.GetElasticVersion();

                        b.Index(h.Document, i =>
                        {
                            i.Id(h.Id!)
                                .Index(h.GetIndex()!);
                            if (h.Routing is not null)
                                i.Routing(h.Routing);
                            if (DefaultPipeline is not null)
                                i.Pipeline(DefaultPipeline);

                            if (HasVersion)
                            {
                                i.IfPrimaryTerm(elasticVersion.PrimaryTerm);
                                i.IfSequenceNumber(elasticVersion.SequenceNumber);
                            }
                        });
                    }
                }).AnyContext();

                var retriedIds = new List<string>();
                if (bulkResult.IsValidResponse)
                {
                    _logger.LogRequest(bulkResult, options.GetQueryLogLevel());
                }
                else
                {
                    var retryResult = await HandleBulkPatchErrorsAsync(bulkResult, results, "ActionPatch", operation, options).AnyContext();
                    modifiedRecords += retryResult.Count;
                    retriedIds = retryResult.Ids;
                }

                var successfulIds = new HashSet<string>(bulkResult.Items?.Where(i => i.IsValid).Select(i => i.Id!) ?? []);
                var modifiedDocuments = modifiedHits.Where(h => successfulIds.Contains(h.Id!)).ToList();
                modifiedRecords += modifiedDocuments.Count;

                if (modifiedDocuments.Count > 0 || retriedIds.Count > 0)
                {
                    var batchIds = modifiedDocuments.Select(h => h.Id!).Concat(retriedIds).ToList();
                    var bulkSuccessIds = modifiedDocuments.Select(h => h.Id!).ToList();
                    notifiedPerBatch = true;

                    if (IsCacheEnabled)
                        await InvalidateCacheAsync(modifiedDocuments.Select(h => h.Document!)).AnyContext();

                    // Notify only for bulk-successful IDs; retriedIds already notified by PatchAsync in HandleBulkPatchErrorsAsync.
                    if (bulkSuccessIds.Count > 0)
                        await SendNotificationsAsync(ChangeType.Saved, bulkSuccessIds, options).AnyContext();

                    try
                    {
                        options.GetUpdatedIdsCallback()?.Invoke(batchIds);
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error calling updated ids callback: {Message}", ex.Message);
                    }
                }

                return true;
            }, options.Clone()).AnyContext();

            affectedRecords += modifiedRecords;
        }
        else
        {
            if (operation is not ScriptPatch and not PartialPatch)
                throw new ArgumentException("Unknown operation type", nameof(operation));

            if (!IsCacheEnabled && operation is ScriptPatch scriptOperation)
            {
                var request = new UpdateByQueryRequest(Indices.Index(String.Join(",", ElasticIndex.GetIndexesByQuery(query))))
                {
                    Query = await ElasticIndex.QueryBuilder.BuildQueryAsync(query, options, new SearchRequestDescriptor<T>()).AnyContext(),
                    Conflicts = Conflicts.Proceed,
                    Script = new Script { Source = scriptOperation.Script, Params = scriptOperation.Params },
                    Pipeline = DefaultPipeline,
                    Version = HasVersion,
                    Refresh = options.GetRefreshMode(DefaultConsistency) != Refresh.False,
                    IgnoreUnavailable = true,
                    WaitForCompletion = false
                };

                var response = await _client.UpdateByQueryAsync(request).AnyContext();
                _logger.LogRequest(response, options.GetQueryLogLevel());
                if (!response.IsValidResponse)
                {
                    throw new DocumentException(response.GetErrorMessage("Error occurred while patching by query"), response.OriginalException());
                }

                if (response.Task is null)
                    throw new DocumentException("Update by query did not return a task identifier.", response.OriginalException());

                var taskId = response.Task.ToString();
                int attempts = 0;
                do
                {
                    attempts++;
                    var taskRequest = new Tasks.GetTasksRequest(taskId) { WaitForCompletion = false };
                    var taskStatus = await _client.Tasks.GetAsync(taskRequest).AnyContext();
                    _logger.LogRequest(taskStatus, options.GetQueryLogLevel());

                    if (!taskStatus.IsValidResponse)
                    {
                        if (taskStatus.ApiCallDetails.HttpStatusCode.GetValueOrDefault() == 404)
                        {
                            _logger.LogWarning("Task {TaskId} not found (404), treating as completed", taskId);
                            break;
                        }

                        _logger.LogError("Error getting task status for {TaskId}: {Error}", taskId, taskStatus.ElasticsearchServerError);
                        if (attempts >= 20)
                            throw new DocumentException($"Failed to get task status for {taskId} after {attempts} attempts");

                        var retryDelay = TimeSpan.FromSeconds(attempts <= 5 ? 1 : 5);
                        await ElasticIndex.Configuration.TimeProvider.SafeDelay(retryDelay, DisposedCancellationToken).AnyContext();
                        continue;
                    }

                    // Extract status values from the raw JSON. The Status property is object? and may be
                    // deserialized as JsonElement or IDictionary<string, object> depending on serializer config.
                    long? created = null, updated = null, deleted = null, versionConflicts = null, total = null;
                    if (taskStatus.Task.Status is JsonElement jsonElement)
                    {
                        total = jsonElement.TryGetProperty("total", out var totalProp) ? totalProp.GetInt64() : 0;
                        created = jsonElement.TryGetProperty("created", out var createdProp) ? createdProp.GetInt64() : 0;
                        updated = jsonElement.TryGetProperty("updated", out var updatedProp) ? updatedProp.GetInt64() : 0;
                        deleted = jsonElement.TryGetProperty("deleted", out var deletedProp) ? deletedProp.GetInt64() : 0;
                        versionConflicts = jsonElement.TryGetProperty("version_conflicts", out var conflictsProp) ? conflictsProp.GetInt64() : 0;
                    }
                    else if (taskStatus.Task.Status is IDictionary<string, object> dict)
                    {
                        total = dict.TryGetValue("total", out var totalVal) ? Convert.ToInt64(totalVal) : 0;
                        created = dict.TryGetValue("created", out var createdVal) ? Convert.ToInt64(createdVal) : 0;
                        updated = dict.TryGetValue("updated", out var updatedVal) ? Convert.ToInt64(updatedVal) : 0;
                        deleted = dict.TryGetValue("deleted", out var deletedVal) ? Convert.ToInt64(deletedVal) : 0;
                        versionConflicts = dict.TryGetValue("version_conflicts", out var conflictsVal) ? Convert.ToInt64(conflictsVal) : 0;
                    }

                    if (taskStatus.Completed)
                    {
                        if (taskStatus.Error is not null)
                            throw new DocumentException($"Script operation task ({taskId}) failed: {taskStatus.Error.Type} - {taskStatus.Error.Reason}", taskStatus.OriginalException());

                        if (versionConflicts > 0)
                            _logger.LogWarning("Script operation task ({TaskId}) completed with {Conflicts} version conflicts", taskId, versionConflicts);
                        else
                            _logger.LogInformation("Script operation task ({TaskId}) completed: Created: {Created} Updated: {Updated} Deleted: {Deleted} Conflicts: {Conflicts} Total: {Total}", taskId, created, updated, deleted, versionConflicts, total);

                        affectedRecords += (created ?? 0) + (updated ?? 0) + (deleted ?? 0);
                        break;
                    }

                    _logger.LogDebug("Checking script operation task ({TaskId}) status: Created: {Created} Updated: {Updated} Deleted: {Deleted} Conflicts: {Conflicts} Total: {Total}", taskId, created, updated, deleted, versionConflicts, total);
                    var delay = TimeSpan.FromSeconds(attempts <= 5 ? 1 : 5);
                    await ElasticIndex.Configuration.TimeProvider.SafeDelay(delay, DisposedCancellationToken).AnyContext();
                } while (!DisposedCancellationToken.IsCancellationRequested);
            }
            else
            {
                if (HasIdentity && !query.GetIncludes().Contains(_idField!.Value))
                    query.Include(_idField!.Value);

                long modifiedInBatch = 0;

                await BatchProcessAsync(query, async results =>
                {
                    var bulkResult = await _client.BulkAsync(b =>
                    {
                        if (DefaultPipeline is not null)
                            b.Pipeline(DefaultPipeline);
                        b.Refresh(Refresh.False);

                        foreach (var h in results.Hits)
                        {
                            if (operation is PartialPatch partialOp && !String.IsNullOrEmpty(DefaultPipeline))
                            {
                                var sourceJson = _client.ElasticsearchClientSettings.SourceSerializer.SerializeToString(h.Document);
                                var sourceNode = JsonNode.Parse(sourceJson);
                                var partialJson = _client.ElasticsearchClientSettings.SourceSerializer.SerializeToString(partialOp.Document);
                                var partialNode = JsonNode.Parse(partialJson);

                                if (sourceNode is JsonObject sourceObj && partialNode is JsonObject partialObj)
                                {
                                    foreach (var prop in partialObj)
                                        sourceObj[prop.Key] = prop.Value?.DeepClone();
                                }

                                if (sourceNode is null)
                                    throw new DocumentException("Failed to parse source document JSON for partial merge.");

                                using var mergedStream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(sourceNode.ToJsonString()));
                                var mergedDoc = _client.ElasticsearchClientSettings.SourceSerializer.Deserialize<T>(mergedStream);
                                var elasticVersion = h.GetElasticVersion();

                                b.Index(mergedDoc, i =>
                                {
                                    i.Id(h.Id!)
                                        .Index(h.GetIndex()!);
                                    if (h.Routing is not null)
                                        i.Routing(h.Routing);
                                    if (DefaultPipeline is not null)
                                        i.Pipeline(DefaultPipeline);

                                    if (HasVersion)
                                    {
                                        i.IfPrimaryTerm(elasticVersion.PrimaryTerm);
                                        i.IfSequenceNumber(elasticVersion.SequenceNumber);
                                    }
                                });
                            }
                            else if (operation is ScriptPatch sp)
                                b.Update<T>(u =>
                                {
                                    u.Id(h.Id!)
                                        .Index(h.GetIndex()!)
                                        .Script(s => s.Source(sp.Script).Params(sp.Params))
                                        .RetriesOnConflict(options.GetRetryCount());
                                    if (h.Routing is not null)
                                        u.Routing(h.Routing);
                                });
                            else if (operation is PartialPatch pp)
                                // TODO: Null-valued properties are silently dropped by the ES client's SourceSerializer
                                // (elastic/elasticsearch-net#8763). Consumers must use ScriptPatch or JsonPatch to set fields to null.
                                b.Update<T, object>(u =>
                                {
                                    u.Id(h.Id!)
                                        .Index(h.GetIndex()!)
                                        .Doc(pp.Document)
                                        .RetriesOnConflict(options.GetRetryCount());
                                    if (h.Routing is not null)
                                        u.Routing(h.Routing);
                                });
                        }
                    }).AnyContext();

                    if (bulkResult.IsValidResponse)
                    {
                        _logger.LogRequest(bulkResult, options.GetQueryLogLevel());
                    }
                    else
                    {
                        _logger.LogErrorRequest(bulkResult, "Error occurred while bulk updating");
                        return false;
                    }

                    var result = BulkResult.From(bulkResult);
                    var updatedIds = results.Hits
                        .Where(h => result.SuccessfulIds.Contains(h.Id!) && !result.NoopIds.Contains(h.Id!))
                        .Select(h => h.Id!).ToList();
                    modifiedInBatch += updatedIds.Count;

                    if (updatedIds.Count > 0)
                    {
                        notifiedPerBatch = true;

                        if (IsCacheEnabled)
                        {
                            // TODO: Invalidate by documents instead of IDs to support custom cache invalidation overrides.
                            await InvalidateCacheAsync(updatedIds).AnyContext();
                        }

                        await SendNotificationsAsync(ChangeType.Saved, updatedIds, options).AnyContext();
                    }

                    try
                    {
                        if (updatedIds.Count > 0)
                            options.GetUpdatedIdsCallback()?.Invoke(updatedIds);
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error calling updated ids callback: {Message}", ex.Message);
                    }

                    return true;
                }, options.Clone()).AnyContext();

                affectedRecords += modifiedInBatch;
            }
        }

        if (affectedRecords > 0)
        {
            if (IsCacheEnabled)
                await InvalidateCacheByQueryAsync(query.As<T>()).AnyContext();

            // Empty list: batch callbacks handle per-document cache invalidation for ActionPatch/JsonPatch.
            // This fires the DocumentsChanged event so subscribers know documents were modified.
            await OnDocumentsChangedAsync(ChangeType.Saved, EmptyList, options).AnyContext();

            if (!notifiedPerBatch)
                await SendQueryNotificationsAsync(ChangeType.Saved, query, options).AnyContext();
        }

        return affectedRecords;
    }

    public Task<long> RemoveAllAsync(RepositoryQueryDescriptor<T> query, CommandOptionsDescriptor<T>? options = null)
    {
        return RemoveAllAsync(query.Configure(), options?.Configure());
    }

    public virtual async Task<long> RemoveAllAsync(IRepositoryQuery query, ICommandOptions? options = null)
    {
        options = ConfigureOptions(options?.As<T>());
        bool hasRemoveListeners = DocumentsChanging.HasHandlers || DocumentsChanged.HasHandlers || DocumentsRemoving.HasHandlers || DocumentsRemoved.HasHandlers;
        if (hasRemoveListeners || (IsCacheEnabled && options.ShouldUseCache(true)))
        {
            var includes = query.GetIncludes();
            foreach (var field in RequiredFields.Select(f => f.Value))
                if (field is not null && !includes.Contains(field))
                    query.Include(field);

            if (!options.HasPageLimit())
                options.PageLimit(1000);

            // Delete whatever matched the query, even if it changed after it was read.
            var removeOptions = options.Clone().SkipVersionCheck();
            if (removeOptions.GetConsistency(DefaultConsistency) != Consistency.Eventual)
                removeOptions.Consistency(Consistency.Eventual);

            return await BatchProcessAsync(query, async results =>
            {
                await RemoveAsync(results.Documents, removeOptions).AnyContext();
                return true;
            }, options).AnyContext();
        }

        // Elasticsearch's delete-by-query snapshots document versions when it begins and skips any document
        // whose version changed before the delete executes (counted as a version conflict via Conflicts.Proceed).
        // Unlike single-document updates, delete-by-query does not support retry_on_conflict, so we re-run the
        // query at the application level until no conflicts remain or the retry budget is exhausted.
        var esQuery = await ElasticIndex.QueryBuilder.BuildQueryAsync(query, options, new SearchRequestDescriptor<T>()).AnyContext();
        var indices = Indices.Index(String.Join(",", ElasticIndex.GetIndexesByQuery(query)));
        int maxAttempts = GetMaxAttempts(options);
        int attempt = 0;
        long totalDeleted = 0;
        long lastConflicts;

        do
        {
            attempt++;
            var response = await _client.DeleteByQueryAsync(new DeleteByQueryRequest(indices)
            {
                // Force a refresh on retry passes so the next snapshot observes the resolved versions and converges.
                Refresh = attempt > 1 || options.GetRefreshMode(DefaultConsistency) != Refresh.False,
                Conflicts = Conflicts.Proceed,
                IgnoreUnavailable = true,
                Query = esQuery
            }, DisposedCancellationToken).AnyContext();
            _logger.LogRequest(response, options.GetQueryLogLevel());

            if (!response.IsValidResponse)
                throw new DocumentException(response.GetErrorMessage("Error removing documents"), response.OriginalException());

            totalDeleted += response.Deleted ?? 0;
            lastConflicts = response.VersionConflicts ?? 0;
        }
        while (lastConflicts > 0 && attempt < maxAttempts && !DisposedCancellationToken.IsCancellationRequested);

        if (totalDeleted > 0)
        {
            if (IsCacheEnabled)
                await InvalidateCacheByQueryAsync(query.As<T>()).AnyContext();

            await OnDocumentsRemovedAsync(EmptyList, options).AnyContext();
            await SendQueryNotificationsAsync(ChangeType.Removed, query, options).AnyContext();
        }

        if (lastConflicts > 0)
            _logger.LogWarning("RemoveAll: {Deleted} records removed after {Attempts} attempts ({Conflicts} unresolved version conflicts)", totalDeleted, attempt, lastConflicts);

        return totalDeleted;
    }

    public Task<long> BatchProcessAsync(RepositoryQueryDescriptor<T> query, Func<FindResults<T>, Task<bool>> processFunc, CommandOptionsDescriptor<T>? options = null)
    {
        return BatchProcessAsync(query.Configure(), processFunc, options?.Configure());
    }

    public Task<long> BatchProcessAsync(IRepositoryQuery query, Func<FindResults<T>, Task<bool>> processFunc, ICommandOptions? options = null)
    {
        return BatchProcessAsAsync(query, processFunc, options);
    }

    public Task<long> BatchProcessAsAsync<TResult>(RepositoryQueryDescriptor<T> query, Func<FindResults<TResult>, Task<bool>> processFunc, CommandOptionsDescriptor<T>? options = null) where TResult : class, new()
    {
        return BatchProcessAsAsync<TResult>(query.Configure(), processFunc, options?.Configure());
    }

    public virtual async Task<long> BatchProcessAsAsync<TResult>(IRepositoryQuery query, Func<FindResults<TResult>, Task<bool>> processFunc, ICommandOptions? options = null)
        where TResult : class, new()
    {
        if (processFunc == null)
            throw new ArgumentNullException(nameof(processFunc));

        if (!ElasticIndex.HasMultipleIndexes)
            await ElasticIndex.EnsureIndexAsync(null).AnyContext();

        options = ConfigureOptions(options?.As<T>());
        if (!options.ShouldUseSnapshotPaging())
            options.SearchAfterPaging();
        if (!options.HasPageLimit())
            options.PageLimit(500);

        long recordsProcessed = 0;
        var results = await FindAsAsync<TResult>(query, options).AnyContext();
        do
        {
            if (results.Hits.Count == 0)
                break;

            if (!await processFunc(results).AnyContext())
            {
                _logger.LogTrace("Aborted batch processing");
                break;
            }

            recordsProcessed += results.Documents.Count;
        } while (await results.NextPageAsync().AnyContext());

        await RefreshForConsistency(query, options).AnyContext();

        _logger.LogTrace("{Processed} records processed", recordsProcessed);
        return recordsProcessed;
    }

    /// <summary>
    /// Registers a field that must always be included when <see cref="RemoveAllAsync(IRepositoryQuery, ICommandOptions)"/>
    /// fetches documents for deletion. This ensures critical fields (needed for cache invalidation,
    /// notifications, or event handlers) are returned even when the caller has specified a restricted
    /// include set. <c>Id</c> and <c>CreatedUtc</c> (when applicable) are registered automatically.
    /// </summary>
    /// <remarks>
    /// To ensure a field is included in <em>all</em> source-filtered operations (not just removes),
    /// use <see cref="ElasticReadOnlyRepositoryBase{T}.AddRequiredField(string)"/> instead.
    /// </remarks>
    [Obsolete("Use AddRequiredField instead. This method will be removed in a future major version.")]
    protected void AddPropertyRequiredForRemove(string field)
    {
        AddRequiredField(field);
    }

    /// <inheritdoc cref="AddPropertyRequiredForRemove(string)"/>
    [Obsolete("Use AddRequiredField instead. This method will be removed in a future major version.")]
    protected void AddPropertyRequiredForRemove(Lazy<string> field)
    {
        AddRequiredField(field);
    }

    /// <inheritdoc cref="AddPropertyRequiredForRemove(string)"/>
    [Obsolete("Use AddRequiredField instead. This method will be removed in a future major version.")]
    protected void AddPropertyRequiredForRemove(Expression<Func<T, object?>> objectPath)
    {
        AddRequiredField(objectPath);
    }

    /// <inheritdoc cref="AddPropertyRequiredForRemove(string)"/>
    [Obsolete("Use AddRequiredField instead. This method will be removed in a future major version.")]
    protected void AddPropertyRequiredForRemove(params Expression<Func<T, object?>>[] objectPaths)
    {
        AddRequiredField(objectPaths);
    }

    protected virtual async Task OnCustomFieldsBeforeQuery(object sender, BeforeQueryEventArgs<T> args)
    {
        var tenantKey = GetTenantKey(args.Query);
        if (String.IsNullOrEmpty(tenantKey))
            return;

        var definitionRepo = ElasticIndex.Configuration.CustomFieldDefinitionRepository;
        if (definitionRepo is null)
        {
            _logger.LogWarning("CustomFieldDefinitionRepository is not configured for index {IndexName}; custom field query resolution skipped", ElasticIndex.Name);
            return;
        }

        var fieldMapping = await definitionRepo.GetFieldMappingAsync(EntityTypeName, tenantKey).AnyContext();
        var mapping = fieldMapping.ToDictionary(kvp => kvp.Key, kvp => kvp.Value.GetIdxName(), StringComparer.OrdinalIgnoreCase);

        args.Options.QueryFieldResolver(mapping.ToHierarchicalFieldResolver("idx."));
    }

    protected virtual async Task OnCustomFieldsDocumentsChanging(object sender, DocumentsChangeEventArgs<T> args)
    {
        var definitionRepo = ElasticIndex.Configuration.CustomFieldDefinitionRepository;
        if (definitionRepo is null)
        {
            _logger.LogWarning("CustomFieldDefinitionRepository is not configured for index {IndexName}; clearing Idx for all documents", ElasticIndex.Name);

            foreach (var doc in args.Documents.Select(d => d.Value))
            {
                var idx = GetDocumentIdx(doc);
                idx.Clear();
            }

            return;
        }

        var tenantGroups = args.Documents.Select(d => d.Value).GroupBy(GetDocumentTenantKey).Where(g => g.Key != null).ToList();

        foreach (var tenant in tenantGroups)
        {
            var fieldDefinitions = await definitionRepo.GetFieldMappingAsync(EntityTypeName, tenant.Key!).AnyContext();

            foreach (var doc in tenant)
            {
                var idx = GetDocumentIdx(doc);
                idx.Clear();

                var customFields = GetDocumentCustomFields(doc);

                foreach (var customField in customFields)
                {
                    if (customField.Value is null)
                        continue;

                    if (!fieldDefinitions.TryGetValue(customField.Key, out var fieldDefinition))
                    {
                        fieldDefinition = await HandleUnmappedCustomField(doc, customField.Key, customField.Value, fieldDefinitions).AnyContext();
                        if (fieldDefinition == null)
                            continue;

                        fieldDefinitions[customField.Key] = fieldDefinition;
                    }

                    if (!ElasticIndex.CustomFieldTypes.TryGetValue(fieldDefinition.IndexType, out var fieldType))
                    {
                        _logger.LogWarning("Field type {IndexType} is not configured for this index {IndexName} for custom field {CustomFieldName}", fieldDefinition.IndexType, ElasticIndex.Name, customField.Key);
                        continue;
                    }

                    var result = await fieldType.ProcessValueAsync(doc, customField.Value, fieldDefinition).AnyContext();

                    SetDocumentCustomField(doc, customField.Key, result.Value);

                    object? idxValue = result.Idx ?? result.Value;
                    if (idxValue is not null)
                        idx[fieldDefinition.GetIdxName()] = idxValue;

                    if (result.IsCustomFieldDefinitionModified)
                        await definitionRepo.SaveAsync(fieldDefinition).AnyContext();
                }

                foreach (var alwaysProcessField in fieldDefinitions.Values.Where(f => f.ProcessMode == CustomFieldProcessMode.AlwaysProcess))
                {
                    if (!ElasticIndex.CustomFieldTypes.TryGetValue(alwaysProcessField.IndexType, out var fieldType))
                    {
                        _logger.LogWarning("Field type {IndexType} is not configured for this index {IndexName} for custom field {CustomFieldName}", alwaysProcessField.IndexType, ElasticIndex.Name, alwaysProcessField.Name);
                        continue;
                    }

                    object? value = GetDocumentCustomField(doc, alwaysProcessField.Name);
                    var result = await fieldType.ProcessValueAsync(doc, value, alwaysProcessField).AnyContext();

                    SetDocumentCustomField(doc, alwaysProcessField.Name, result.Value);

                    object? alwaysIdxValue = result.Idx ?? result.Value;
                    if (alwaysIdxValue is not null)
                        idx[alwaysProcessField.GetIdxName()] = alwaysIdxValue;

                    if (result.IsCustomFieldDefinitionModified)
                        await definitionRepo.SaveAsync(alwaysProcessField).AnyContext();
                }
            }
        }
    }

    protected virtual async Task<CustomFieldDefinition?> HandleUnmappedCustomField(T document, string name, object value, IDictionary<string, CustomFieldDefinition> existingFields)
    {
        if (!AutoCreateCustomFields)
            return null;

        var tenantKey = GetDocumentTenantKey(document);
        if (String.IsNullOrEmpty(tenantKey))
            return null;

        var definitionRepo = ElasticIndex.Configuration.CustomFieldDefinitionRepository;
        if (definitionRepo is null)
            throw new RepositoryException("Custom field definition repository is not configured.");

        return await definitionRepo.AddFieldAsync(EntityTypeName, tenantKey, name, StringFieldType.IndexType).AnyContext();
    }

    /// <summary>
    /// Gets the tenant key from the document for custom field tenant-scoped lookups.
    /// </summary>
    protected string? GetDocumentTenantKey(T document)
    {
        return document switch
        {
            IHaveCustomFields f => f.GetTenantKey(),
            IHaveVirtualCustomFields v => v.GetTenantKey(),
            _ => null
        };
    }

    /// <summary>
    /// Gets the custom fields dictionary from the document (<c>Data</c> for <see cref="IHaveCustomFields"/>,
    /// or the virtual fields collection for <see cref="IHaveVirtualCustomFields"/>).
    /// </summary>
    protected IDictionary<string, object?> GetDocumentCustomFields(T document)
    {
        ArgumentNullException.ThrowIfNull(document);

        return document switch
        {
            IHaveCustomFields f => f.Data,
            IHaveVirtualCustomFields v => v.GetCustomFields(),
            _ => throw new RepositoryException($"Document type {document.GetType().Name} does not implement IHaveCustomFields or IHaveVirtualCustomFields.")
        };
    }

    /// <summary>
    /// Sets a custom field value on the document. If <paramref name="value"/> is <c>null</c>,
    /// the field is removed via <see cref="RemoveDocumentCustomField"/> to prevent stale data.
    /// </summary>
    protected void SetDocumentCustomField(T document, string name, object? value)
    {
        ArgumentNullException.ThrowIfNull(document);

        if (value is null)
        {
            RemoveDocumentCustomField(document, name);
            return;
        }

        switch (document)
        {
            case IHaveCustomFields f:
                f.Data[name] = value;
                return;
            case IHaveVirtualCustomFields v:
                v.SetCustomField(name, value);
                return;
            default:
                throw new RepositoryException($"Document type {document.GetType().Name} does not implement IHaveCustomFields or IHaveVirtualCustomFields.");
        }
    }

    /// <summary>
    /// Removes a custom field from the document's data store. For <see cref="IHaveCustomFields"/>
    /// documents this removes the key from <c>Data</c>; for <see cref="IHaveVirtualCustomFields"/>
    /// it delegates to <see cref="IHaveVirtualCustomFields.RemoveCustomField"/>.
    /// </summary>
    protected void RemoveDocumentCustomField(T document, string name)
    {
        ArgumentNullException.ThrowIfNull(document);

        switch (document)
        {
            case IHaveCustomFields f:
                f.Data.Remove(name);
                return;
            case IHaveVirtualCustomFields v:
                v.RemoveCustomField(name);
                return;
            default:
                throw new RepositoryException($"Document type {document.GetType().Name} does not implement IHaveCustomFields or IHaveVirtualCustomFields.");
        }
    }

    /// <summary>
    /// Gets a single custom field value by name from the document.
    /// </summary>
    protected object? GetDocumentCustomField(T document, string name)
    {
        ArgumentNullException.ThrowIfNull(document);

        return document switch
        {
            IHaveCustomFields f => f.Data.GetValueOrDefault(name),
            IHaveVirtualCustomFields v => v.GetCustomField(name),
            _ => throw new RepositoryException($"Document type {document.GetType().Name} does not implement IHaveCustomFields or IHaveVirtualCustomFields.")
        };
    }

    /// <summary>
    /// Gets the indexed custom field values dictionary (<c>Idx</c>) from the document.
    /// </summary>
    protected IDictionary<string, object> GetDocumentIdx(T document)
    {
        ArgumentNullException.ThrowIfNull(document);

        return document switch
        {
            IHaveCustomFields f => f.Idx,
            IHaveVirtualCustomFields v => v.Idx,
            _ => throw new RepositoryException($"Document type {document.GetType().Name} does not implement IHaveCustomFields or IHaveVirtualCustomFields.")
        };
    }

    protected virtual string? GetTenantKey(IRepositoryQuery query)
    {
        return null;
    }

    public AsyncEvent<DocumentsEventArgs<T>> DocumentsAdding { get; } = new AsyncEvent<DocumentsEventArgs<T>>();

    private static string GetDocumentJoinKey(T? document)
    {
        ArgumentNullException.ThrowIfNull(document);

        if (String.IsNullOrEmpty(document.Id))
            throw new ArgumentException("Document is missing an Id before save.", nameof(document));

        return document.Id;
    }

    private async Task OnDocumentsAddingAsync(IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        if (HasDateTracking)
        {
            var timeProvider = ElasticIndex.Configuration.TimeProvider;

            foreach (var document in documents)
                SetDocumentDates(document, timeProvider);
        }
        else if (HasCreatedDate)
        {
            documents.OfType<IHaveCreatedDate>().SetCreatedDates(ElasticIndex.Configuration.TimeProvider);
        }

        if (DocumentsAdding is { HasHandlers: true })
            await DocumentsAdding.InvokeAsync(this, new DocumentsEventArgs<T>(documents, this, options)).AnyContext();

        documents.EnsureIds(ElasticIndex.CreateDocumentId, ElasticIndex.Configuration.TimeProvider);

        await OnDocumentsChangingAsync(ChangeType.Added, documents, options).AnyContext();
    }

    public AsyncEvent<DocumentsEventArgs<T>> DocumentsAdded { get; } = new AsyncEvent<DocumentsEventArgs<T>>();

    private async Task OnDocumentsAddedAsync(IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        var modifiedDocs = documents.Select(d => new ModifiedDocument<T>(d, null)).ToList();
        var cacheError = await RunHandlersAsync(() => InvalidateCacheAsync(modifiedDocs, ChangeType.Added)).AnyContext();

        if (DocumentsAdded is { HasHandlers: true })
            await DocumentsAdded.InvokeAsync(this, new DocumentsEventArgs<T>(documents, this, options)).AnyContext();

        await RaiseDocumentsChangedAsync(ChangeType.Added, modifiedDocs, options).AnyContext();
        await SendNotificationsAsync(ChangeType.Added, modifiedDocs, options).AnyContext();
        cacheError?.Throw();
    }

    public AsyncEvent<ModifiedDocumentsEventArgs<T>> DocumentsSaving { get; } = new AsyncEvent<ModifiedDocumentsEventArgs<T>>();

    private async Task OnDocumentsSavingAsync(IReadOnlyCollection<T> documents, IReadOnlyCollection<T> originalDocuments, ICommandOptions options)
    {
        if (documents.Count == 0)
            return;

        if (HasDateTracking)
        {
            var timeProvider = ElasticIndex.Configuration.TimeProvider;

            foreach (var document in documents)
                SetDocumentDates(document, timeProvider);
        }

        documents.EnsureIds(ElasticIndex.CreateDocumentId, ElasticIndex.Configuration.TimeProvider);

        var modifiedDocs = originalDocuments.FullOuterJoin(
            documents, GetDocumentJoinKey, GetDocumentJoinKey,
            (original, modified, id) => new { Id = id, Original = original, Modified = modified }).Select(m =>
            {
                T current = m.Modified ?? m.Original ?? throw new DocumentException($"Full outer join produced no document for id {m.Id}.");
                return new ModifiedDocument<T>(current, m.Modified is not null ? m.Original : null);
            }).ToList();

        if (DocumentsSaving is { HasHandlers: true })
            await DocumentsSaving.InvokeAsync(this, new ModifiedDocumentsEventArgs<T>(modifiedDocs, this, options)).AnyContext();

        await OnDocumentsChangingAsync(ChangeType.Saved, modifiedDocs, options).AnyContext();
    }

    public AsyncEvent<ModifiedDocumentsEventArgs<T>> DocumentsSaved { get; } = new AsyncEvent<ModifiedDocumentsEventArgs<T>>();

    private async Task OnDocumentsSavedAsync(IReadOnlyCollection<T> documents, IReadOnlyCollection<T> originalDocuments, ICommandOptions options)
    {
        var modifiedDocs = originalDocuments.FullOuterJoin(
            documents, GetDocumentJoinKey, GetDocumentJoinKey,
            (original, modified, id) => new { Id = id, Original = original, Modified = modified }).Select(m =>
            {
                T current = m.Modified ?? m.Original ?? throw new DocumentException($"Full outer join produced no document for id {m.Id}.");
                return new ModifiedDocument<T>(current, m.Modified is not null ? m.Original : null);
            }).ToList();

        var cacheError = await RunHandlersAsync(async () =>
        {
            if (SupportsSoftDeletes && IsCacheEnabled)
            {
                string[] deletedIds = modifiedDocs.Where(d => ((ISupportSoftDeletes)d.Value).IsDeleted).Select(m => m.Value.Id).ToArray();
                if (deletedIds.Length > 0)
                    await Cache.ListAddAsync("deleted", deletedIds, TimeSpan.FromSeconds(30)).AnyContext();

                string[] undeletedIds = modifiedDocs.Where(d => ((ISupportSoftDeletes)d.Value).IsDeleted == false).Select(m => m.Value.Id).ToArray();
                if (undeletedIds.Length > 0)
                    await Cache.ListRemoveAsync("deleted", undeletedIds).AnyContext();
            }

            await InvalidateCacheAsync(modifiedDocs, ChangeType.Saved).AnyContext();
        }).AnyContext();

        if (DocumentsSaved is { HasHandlers: true })
            await DocumentsSaved.InvokeAsync(this, new ModifiedDocumentsEventArgs<T>(modifiedDocs, this, options)).AnyContext();

        await RaiseDocumentsChangedAsync(ChangeType.Saved, modifiedDocs, options).AnyContext();
        await SendNotificationsAsync(ChangeType.Saved, modifiedDocs, options).AnyContext();
        cacheError?.Throw();
    }

    public AsyncEvent<DocumentsEventArgs<T>> DocumentsRemoving { get; } = new AsyncEvent<DocumentsEventArgs<T>>();

    private async Task OnDocumentsRemovingAsync(IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        if (DocumentsRemoving is { HasHandlers: true })
            await DocumentsRemoving.InvokeAsync(this, new DocumentsEventArgs<T>(documents, this, options)).AnyContext();

        await OnDocumentsChangingAsync(ChangeType.Removed, documents, options).AnyContext();
    }

    public AsyncEvent<DocumentsEventArgs<T>> DocumentsRemoved { get; } = new AsyncEvent<DocumentsEventArgs<T>>();

    private async Task OnDocumentsRemovedAsync(IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        var modifiedDocs = documents.Select(d => new ModifiedDocument<T>(d, null)).ToList();
        var cacheError = await RunHandlersAsync(() => InvalidateCacheAsync(modifiedDocs, ChangeType.Removed)).AnyContext();

        if (DocumentsRemoved is { HasHandlers: true })
            await DocumentsRemoved.InvokeAsync(this, new DocumentsEventArgs<T>(documents, this, options)).AnyContext();

        await RaiseDocumentsChangedAsync(ChangeType.Removed, modifiedDocs, options).AnyContext();
        await SendNotificationsAsync(ChangeType.Removed, documents, options).AnyContext();
        cacheError?.Throw();
    }

    public AsyncEvent<DocumentsChangeEventArgs<T>> DocumentsChanging { get; } = new AsyncEvent<DocumentsChangeEventArgs<T>>();

    private Task OnDocumentsChangingAsync(ChangeType changeType, IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        if (DocumentsChanging == null || !DocumentsChanging.HasHandlers)
            return Task.CompletedTask;

        return OnDocumentsChangingAsync(changeType, documents.Select(d => new ModifiedDocument<T>(d, null)).ToList(), options);
    }

    private Task OnDocumentsChangingAsync(ChangeType changeType, IReadOnlyCollection<ModifiedDocument<T>> documents, ICommandOptions options)
    {
        if (DocumentsChanging == null || !DocumentsChanging.HasHandlers)
            return Task.CompletedTask;

        return DocumentsChanging.InvokeAsync(this, new DocumentsChangeEventArgs<T>(changeType, documents, this, options));
    }

    public AsyncEvent<DocumentsChangeEventArgs<T>> DocumentsChanged { get; } = new AsyncEvent<DocumentsChangeEventArgs<T>>();

    private Task OnDocumentsChangedAsync(ChangeType changeType, IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        return OnDocumentsChangedAsync(changeType, documents.Select(d => new ModifiedDocument<T>(d, null)).ToList(), options);
    }

    private async Task OnDocumentsChangedAsync(ChangeType changeType, IReadOnlyCollection<ModifiedDocument<T>> documents, ICommandOptions options)
    {
        await InvalidateCacheAsync(documents, changeType).AnyContext();
        await RaiseDocumentsChangedAsync(changeType, documents, options).AnyContext();
    }

    private async Task RaiseDocumentsChangedAsync(ChangeType changeType, IReadOnlyCollection<ModifiedDocument<T>> documents, ICommandOptions options)
    {
        if (DocumentsChanged is { HasHandlers: true })
            await DocumentsChanged.InvokeAsync(this, new DocumentsChangeEventArgs<T>(changeType, documents, this, options)).AnyContext();
    }

    private async Task<IReadOnlyCollection<T>> GetOriginalDocumentsAsync(Ids ids, ICommandOptions options)
    {
        if (!options.GetOriginalsEnabled(OriginalsEnabled) || ids.Count is 0)
            return EmptyList;

        var originals = options.GetOriginals<T>().ToList();
        foreach (var original in originals)
            ids.RemoveAll(id => id.Value == original.Id);

        var stored = await GetByIdsAsync(ids, o => options.Clone().ReadCache().As<T>()).AnyContext();
        originals.AddRange(stored);

        // A child that moved to another parent is still stored under its old route.
        if (HasParent && stored.Count < ids.Count)
        {
            var missingIds = new Ids(ids.Select(id => id.Value).Except(stored.Select(d => d.Id)));
            originals.AddRange(await GetByIdsAsync(missingIds, o => options.Clone().ReadCache().As<T>()).AnyContext());
        }

        return originals.AsReadOnly();
    }

    private async Task<WriteResult[]> IndexDocumentsAsync(IReadOnlyList<T> documents, bool isCreateOperation, ICommandOptions options)
    {
        if (ElasticIndex.HasMultipleIndexes)
        {
            foreach (var documentGroup in documents.GroupBy(ElasticIndex.GetIndex))
                await ElasticIndex.EnsureIndexAsync(documentGroup.First()).AnyContext();
        }
        else
        {
            await ElasticIndex.EnsureIndexAsync(null).AnyContext();
        }

        return await WriteWithRetriesAsync(documents, isCreateOperation ? "adding" : "saving", options.GetRetryCount(),
            pending => SendWriteAsync(pending.Count, () => pending.Count is 1
                ? IndexSingleDocumentAsync(pending[0], isCreateOperation, options)
                : IndexDocumentsBulkAsync(pending, isCreateOperation, options)),
            hasVersionCheck: d => !isCreateOperation && GetVersionToCheck(d, options) is not null).AnyContext();
    }

    private async Task<WriteResult[]> IndexSingleDocumentAsync(T document, bool isCreateOperation, ICommandOptions options)
    {
        var response = await _client.IndexAsync(document, i =>
        {
            i.OpType(isCreateOperation ? OpType.Create : OpType.Index);
            if (DefaultPipeline is not null)
                i.Pipeline(DefaultPipeline);
            i.Refresh(options.GetRefreshMode(DefaultConsistency));

            if (GetParentIdFunc is not null)
                i.Routing(GetParentIdFunc(document));

            i.Index(ElasticIndex.GetIndex(document));

            if (!isCreateOperation && GetVersionToCheck(document, options) is { } version)
            {
                i.IfPrimaryTerm(version.PrimaryTerm);
                i.IfSeqNo(version.SequenceNumber);
            }
        }).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        var result = WriteResult.From(response, response.GetElasticVersion());
        SetVersionIfWritten(document, result);
        return [result];
    }

    private async Task<WriteResult[]> IndexDocumentsBulkAsync(IReadOnlyList<T> documents, bool isCreateOperation, ICommandOptions options)
    {
        var bulkRequest = new BulkRequest();
        bulkRequest.Operations = documents.Select(d =>
        {
            var routing = GetParentIdFunc?.Invoke(d);
            var index = ElasticIndex.GetIndex(d);

            if (isCreateOperation)
            {
                var createOperation = new BulkCreateOperation<T>(d) { Pipeline = DefaultPipeline };
                if (routing != null)
                    createOperation.Routing = routing;
                createOperation.Index = index;
                return (IBulkOperation)createOperation;
            }

            var indexOperation = new BulkIndexOperation<T>(d) { Pipeline = DefaultPipeline };
            if (routing != null)
                indexOperation.Routing = routing;
            indexOperation.Index = index;
            if (GetVersionToCheck(d, options) is { } version)
            {
                indexOperation.IfSequenceNumber = version.SequenceNumber;
                indexOperation.IfPrimaryTerm = version.PrimaryTerm;
            }
            return indexOperation;
        }).ToList();
        bulkRequest.Refresh = options.GetRefreshMode(DefaultConsistency);

        var response = await _client.BulkAsync(bulkRequest).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());

        var results = WriteResult.From(response, documents.Count);
        for (int i = 0; i < results.Length; i++)
            SetVersionIfWritten(documents[i], results[i]);

        return results;
    }

    private static ElasticDocumentVersion? GetVersionToCheck(T document, ICommandOptions options)
    {
        if (!HasVersion || options.ShouldSkipVersionCheck())
            return null;

        var version = ((IVersioned)document).GetElasticVersion();

        if (!CanCheckVersion(version))
            throw new DocumentVersioningNotSupportedException($"Can't check the version of document {document.Id} because its index has sequence numbers disabled. Use SkipVersionCheck() to write it without a check.");

        return version;
    }

    /// <summary>An index with sequence numbers disabled returns -2, and Elasticsearch accepts that value back as an unchecked write.</summary>
    private static bool CanCheckVersion(ElasticDocumentVersion version) => version.SequenceNumber >= 0;

    private static ElasticDocumentVersion? GetVersionToRemove(T document, ICommandOptions options)
    {
        var version = GetVersionToCheck(document, options);

        // A document that was never read or saved has no version to check.
        return version is { IsEmpty: true } ? null : version;
    }

    private static void SetVersionIfWritten(T document, in WriteResult result)
    {
        if (HasVersion && result.Status is WriteStatus.Succeeded)
            ((IVersioned)document).Version = result.Version;
    }

    /// <summary>
    /// Sends the documents, then resends the ones Elasticsearch rejected, up to <paramref name="retries"/> times
    /// and for as long as <see cref="_maxWriteRetryTime"/> allows. The first retry is always sent, because Elasticsearch can take
    /// a minute to report that a shard is unavailable.
    /// Conflicts are only retried when <paramref name="sendAsync"/> reads the document again. Returns one result per document, in order.
    /// </summary>
    private async Task<WriteResult[]> WriteWithRetriesAsync<TItem>(IReadOnlyList<TItem> documents, string action, int retries, Func<IReadOnlyList<TItem>, Task<WriteResult[]>> sendAsync, bool retryConflicts = false, Func<TItem, bool>? hasVersionCheck = null)
    {
        var timeProvider = ElasticIndex.Configuration.TimeProvider;
        long startTimestamp = timeProvider.GetTimestamp();
        var results = await sendAsync(documents).AnyContext();

        // After a write block, the alias can point to a new index. A version of the old index can belong to a newer change there.
        bool ShouldRetry(int i) => results[i].Status switch
        {
            WriteStatus.Rejected => true,
            WriteStatus.Blocked => hasVersionCheck?.Invoke(documents[i]) is not true,
            WriteStatus.Conflict => retryConflicts,
            _ => false
        };

        for (int retry = 1; retry <= retries; retry++)
        {
            int[] pending = Enumerable.Range(0, results.Length).Where(ShouldRetry).ToArray();
            if (pending.Length is 0)
                break;

            var delay = GetWriteRetryDelay(retry);
            if (retry > 1 && timeProvider.GetElapsedTime(startTimestamp) + delay > _maxWriteRetryTime)
                break;

            _logger.LogWarning("Error {Action} {FailedCount} of {DocumentCount} {EntityType} documents, retry {Retry} of {Retries} in {Delay:g}: {Error}",
                action, pending.Length, documents.Count, EntityTypeName, retry, retries, delay, results[pending[0]].Error);

            await timeProvider.SafeDelay(delay, DisposedCancellationToken).AnyContext();
            if (DisposedCancellationToken.IsCancellationRequested)
                break;

            var retried = await sendAsync(pending.Select(i => documents[i]).ToList()).AnyContext();
            for (int i = 0; i < pending.Length; i++)
                results[pending[i]] = retried[i];
        }

        return results;
    }

    /// <summary>
    /// When the connection drops in the middle of an answer, the client throws instead of returning a response.
    /// Elasticsearch may have applied the write by then, so report it as failed.
    /// </summary>
    private static async Task<WriteResult[]> SendWriteAsync(int documentCount, Func<Task<WriteResult[]>> sendAsync)
    {
        try
        {
            return await sendAsync().AnyContext();
        }
        catch (UnexpectedTransportException ex)
        {
            return Enumerable.Repeat(new WriteResult(WriteStatus.Failed, ex.Message, ex), documentCount).ToArray();
        }
    }

    /// <summary>Doubles from 50 ms up to 2 seconds. Half of each wait is random so that writers rejected together don't all come back together.</summary>
    internal static TimeSpan GetWriteRetryDelay(int retry)
    {
        double maxDelay = Math.Min(50 * Math.Pow(2, retry - 1), 2000);
        return TimeSpan.FromMilliseconds(maxDelay * (0.5 + 0.5 * Random.Shared.NextDouble()));
    }

    private static List<T> GetSuccessfulDocuments(List<T> documents, WriteResult[] results)
    {
        if (Array.TrueForAll(results, r => r.Status is WriteStatus.Succeeded))
            return documents;

        return documents.Where((_, i) => results[i].Status is WriteStatus.Succeeded).ToList();
    }

    private async Task InvalidateFailedWritesAsync(IReadOnlyList<T> documents, WriteResult[] results, IReadOnlyCollection<T>? originalDocuments = null)
    {
        var failed = documents.Where((_, i) => results[i].IsStoredDocumentUnknown).ToList();
        if (failed.Count is 0)
            return;

        var originals = (originalDocuments ?? []).ToLookup(o => o.Id);
        try
        {
            await InvalidateCacheAsync(failed.Select(d => new ModifiedDocument<T>(d, originals[d.Id].FirstOrDefault())).ToList()).AnyContext();
        }
        catch (Exception ex)
        {
            // The caller has to see why the write failed, and which documents were written.
            _logger.LogError(ex, "Error removing {FailedCount} {EntityType} documents from the cache after a failed write: {Message}", failed.Count, EntityTypeName, ex.Message);
        }
    }

    /// <summary>Runs what follows a write. Logs and returns its error, so that the caller can finish and report failed writes first.</summary>
    private async Task<ExceptionDispatchInfo?> RunHandlersAsync(Func<Task> handlers)
    {
        try
        {
            await handlers().AnyContext();
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in the event handlers or the cache after writing {EntityType} documents: {Message}", EntityTypeName, ex.Message);
            return ExceptionDispatchInfo.Capture(ex);
        }
    }

    /// <summary>Throws the error of the failed writes, or the one of the handlers when all writes succeeded.</summary>
    private void ThrowForFailedWrites(IReadOnlyList<T> documents, WriteResult[] results, string action, ExceptionDispatchInfo? handlerError = null, bool isCreateOperation = false)
    {
        ThrowForFailedWrites(documents, results, action, d => (d.Id, ElasticIndex.GetIndex(d), (d as IVersioned)?.Version), handlerError, isCreateOperation);
    }

    private void ThrowForFailedWrites<TItem>(IReadOnlyList<TItem> documents, WriteResult[] results, string action, Func<TItem, (string Id, string Index, string? Version)> describe, ExceptionDispatchInfo? handlerError = null, bool isCreateOperation = false)
    {
        if (Array.TrueForAll(results, r => r.Status is WriteStatus.Succeeded))
        {
            handlerError?.Throw();
            return;
        }

        var failures = results.Where(r => r.Status is not WriteStatus.Succeeded).ToList();
        string counts = String.Join(", ", failures.CountBy(r => r.Status).Select(c => $"{c.Value} {c.Key}"));

        // Callers often ignore duplicates, so an add only reports them when nothing else failed.
        var failure = failures.MaxBy(r => isCreateOperation && r.Status is WriteStatus.Conflict ? WriteStatus.Succeeded : r.Status);

        var ids = new List<string>(MaxReportedIds);

        for (int i = 0; i < results.Length; i++)
        {
            var result = results[i];
            if (result.Status is WriteStatus.Succeeded)
                continue;

            var document = describe(documents[i]);
            if (ids.Count < MaxReportedIds)
                ids.Add(document.Id);

            if (result.Status is WriteStatus.Conflict && !isCreateOperation)
                _logger.LogWarning("Version conflict while {Action} {Index}/{Id} at version {ExpectedVersion}: {Error}", action, document.Index, document.Id, document.Version, result.Error);
        }

        string message = $"Error {action} {failures.Count} of {results.Length} documents (ids: {String.Join(", ", ids)}{(failures.Count > MaxReportedIds ? ", ..." : "")}): {counts}. {failure.Error}";
        throw failure.Status switch
        {
            WriteStatus.VersioningNotSupported => new DocumentVersioningNotSupportedException(message, failure.Exception),
            WriteStatus.Conflict when isCreateOperation => new DuplicateDocumentException(message, failure.Exception),
            WriteStatus.Conflict => new VersionConflictDocumentException(message, failure.Exception),
            _ => new DocumentException(message, failure.Exception)
        };
    }

    private async Task<(long Count, List<string> Ids)> HandleBulkPatchErrorsAsync(BulkResponse bulkResponse, FindResults<T> results, string patchType, IPatchOperation operation, ICommandOptions options)
    {
        var result = BulkResult.From(bulkResponse);
        if (result.HasTransportError || result.FatalIds.Count > 0 || result.RetryableIds.Count > 0)
        {
            _logger.LogErrorRequest(bulkResponse, "Error occurred while bulk updating");
            ThrowForBulkPatchErrors(result);
        }

        var retriedIds = new List<string>();
        if (result.HasConflicts)
        {
            _logger.LogRequest(bulkResponse, options.GetQueryLogLevel());
            _logger.LogInformation("Bulk {PatchType} had {ConflictCount} version conflicts, re-fetching and retrying", patchType, result.ConflictIds.Count);

            foreach (var hit in results.Hits)
            {
                if (hit.Id is null || !result.ConflictIds.Contains(hit.Id))
                    continue;

                if (await PatchAsync(new Id(hit.Id, hit.Routing), operation, options).AnyContext())
                    retriedIds.Add(hit.Id);
            }
        }

        return (retriedIds.Count, retriedIds);
    }

    private static void ThrowForBulkPatchErrors(BulkResult result)
    {
        if (result.IsSuccess)
            return;

        if (result.HasTransportError)
        {
            if (result.TransportException is not null)
                throw new DocumentException(result.TransportError ?? "Unknown transport error", result.TransportException);

            throw new DocumentException(result.TransportError ?? "Unknown transport error");
        }

        int totalErrors = result.ConflictIds.Count + result.RetryableIds.Count + result.FatalIds.Count;

        if (result.HasConflicts)
            throw new VersionConflictDocumentException($"Error patching documents: {result.ConflictIds.Count} conflicts ({totalErrors} total errors)");

        throw new DocumentException($"Error patching documents: {totalErrors} failures");
    }

    /// <summary>
    /// Gets or sets whether entity change notifications are published to the message bus.
    /// When enabled, <see cref="Foundatio.Repositories.Models.EntityChanged"/> messages are published
    /// after add, save, and remove operations. Defaults to <c>true</c> if a message bus is configured.
    /// </summary>
    protected bool NotificationsEnabled { get; set; }

    /// <summary>
    /// Gets or sets whether original document state is tracked during save operations.
    /// When enabled, the original document is preserved before modifications, allowing
    /// change detection (e.g., for soft delete transitions). Defaults to <c>false</c>.
    /// </summary>
    protected bool OriginalsEnabled { get; set; }

    /// <summary>
    /// Gets or sets whether notifications for multiple documents are batched together.
    /// When enabled, bulk operations may consolidate notifications. Defaults to <c>false</c>.
    /// </summary>
    public bool BatchNotifications { get; set; }

    private TimeSpan? _notificationDeliveryDelay;

    /// <summary>
    /// Gets or sets the delivery delay for entity change notifications.
    /// When set, notifications are delayed by the specified duration before being delivered
    /// to subscribers. This can be useful to allow Elasticsearch indexing to complete before
    /// consumers read the updated documents. Defaults to <c>null</c> (immediate delivery).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Warning:</b> Only set a delay if your message bus implementation supports delayed delivery.
    /// Message buses that do not support delayed delivery may silently drop messages, resulting in
    /// message loss. The in-memory message bus supports delayed delivery, but other implementations
    /// may not.
    /// </para>
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the value is negative.</exception>
    protected TimeSpan? NotificationDeliveryDelay
    {
        get => _notificationDeliveryDelay;
        set
        {
            if (value.HasValue && value.Value < TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(value), "Delivery delay cannot be negative.");
            _notificationDeliveryDelay = value;
        }
    }

    private Task SendNotificationsAsync(ChangeType changeType, IReadOnlyCollection<T> documents, ICommandOptions options)
    {
        return SendNotificationsAsync(changeType, documents.Select(d => new ModifiedDocument<T>(d, null)).ToList(), options);
    }

    private Task SendNotificationsAsync(ChangeType changeType, IReadOnlyCollection<string> ids, ICommandOptions options)
    {
        if (!NotificationsEnabled || !options.ShouldNotify())
            return Task.CompletedTask;

        var delay = NotificationDeliveryDelay;
        if (ids.Count is 0)
        {
            return PublishMessageAsync(new EntityChanged
            {
                ChangeType = changeType,
                Type = EntityTypeName
            }, delay);
        }

        var tasks = new List<Task>(ids.Count);
        foreach (string id in ids)
        {
            tasks.Add(PublishMessageAsync(new EntityChanged
            {
                ChangeType = changeType,
                Id = id,
                Type = EntityTypeName
            }, delay));
        }

        return Task.WhenAll(tasks);
    }

    protected virtual Task SendQueryNotificationsAsync(ChangeType changeType, IRepositoryQuery query, ICommandOptions options)
    {
        if (!NotificationsEnabled || !options.ShouldNotify())
            return Task.CompletedTask;

        var delay = NotificationDeliveryDelay;
        var ids = query.GetIds();
        if (ids.Count > 0)
        {
            var tasks = new List<Task>(ids.Count);
            foreach (string id in ids)
            {
                tasks.Add(PublishMessageAsync(new EntityChanged
                {
                    ChangeType = changeType,
                    Id = id,
                    Type = EntityTypeName
                }, delay));
            }

            return Task.WhenAll(tasks);
        }

        return PublishMessageAsync(new EntityChanged
        {
            ChangeType = changeType,
            Type = EntityTypeName
        }, delay);
    }

    protected virtual Task SendNotificationsAsync(ChangeType changeType, IReadOnlyCollection<ModifiedDocument<T>> documents, ICommandOptions options)
    {
        if (!NotificationsEnabled || !options.ShouldNotify())
            return Task.CompletedTask;

        var delay = NotificationDeliveryDelay;
        if (documents.Count == 0)
            return PublishChangeTypeMessageAsync(changeType, (T?)null, delay);

        var tasks = new List<Task>(documents.Count);
        if (BatchNotifications && documents.Count > 1)
        {
            // TODO: This needs to support batch notifications
            if (!SupportsSoftDeletes || changeType != ChangeType.Saved)
            {
                foreach (var doc in documents.Select(d => d.Value))
                    tasks.Add(PublishChangeTypeMessageAsync(changeType, doc, delay));

                return Task.WhenAll(tasks);
            }

            bool allDeleted = documents.All(d => d.Original != null && ((ISupportSoftDeletes)d.Original).IsDeleted == false && ((ISupportSoftDeletes)d.Value).IsDeleted);
            foreach (var doc in documents.Select(d => d.Value))
                tasks.Add(PublishChangeTypeMessageAsync(allDeleted ? ChangeType.Removed : changeType, doc, delay));

            return Task.WhenAll(tasks);
        }

        if (!SupportsSoftDeletes)
        {
            foreach (var d in documents)
                tasks.Add(PublishChangeTypeMessageAsync(changeType, d.Value, delay));

            return Task.WhenAll(tasks);
        }

        foreach (var d in documents)
        {
            var docChangeType = changeType;
            if (d.Original != null)
            {
                var document = (ISupportSoftDeletes)d.Value;
                var original = (ISupportSoftDeletes)d.Original;
                if (original.IsDeleted == false && document.IsDeleted)
                    docChangeType = ChangeType.Removed;
            }

            tasks.Add(PublishChangeTypeMessageAsync(docChangeType, d.Value, delay));
        }

        return Task.WhenAll(tasks);
    }

    protected virtual Task PublishChangeTypeMessageAsync(ChangeType changeType, T? document, TimeSpan? delay)
    {
        return PublishChangeTypeMessageAsync(changeType, document, null, delay);
    }

    protected virtual Task PublishChangeTypeMessageAsync(ChangeType changeType, T? document, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
    {
        return PublishChangeTypeMessageAsync(changeType, document?.Id, data, delay);
    }

    protected virtual Task PublishChangeTypeMessageAsync(ChangeType changeType, string? id, IDictionary<string, object?>? data = null, TimeSpan? delay = null)
    {
        if (!NotificationsEnabled)
            return Task.CompletedTask;

        return PublishMessageAsync(new EntityChanged
        {
            ChangeType = changeType,
            Id = id,
            Type = EntityTypeName,
            Data = new DataDictionary(data)
        }, delay);
    }

    protected virtual async Task PublishMessageAsync(EntityChanged message, TimeSpan? delay = null)
    {
        if (!NotificationsEnabled || _messagePublisher == null)
            return;

        if (BeforePublishEntityChanged is { HasHandlers: true })
        {
            var eventArgs = new BeforePublishEntityChangedEventArgs<T>(this, message);
            await BeforePublishEntityChanged.InvokeAsync(this, eventArgs).AnyContext();
            if (eventArgs.Cancel)
                return;
        }

        await _messagePublisher.PublishAsync(message, new MessageOptions { DeliveryDelay = delay }).AnyContext();
    }

    public AsyncEvent<BeforePublishEntityChangedEventArgs<T>> BeforePublishEntityChanged { get; } = new AsyncEvent<BeforePublishEntityChangedEventArgs<T>>();

    /// <summary>
    /// Returns the Elasticsearch dot-path for the updated timestamp field (e.g., <c>"updatedUtc"</c>
    /// or <c>"metaData.dateUpdatedUtc"</c>). Called only when <see cref="HasDateTracking"/> is <c>true</c>.
    /// </summary>
    /// <exception cref="RepositoryException">
    /// Thrown when <see cref="HasDateTracking"/> is <c>true</c> but no field path is available.
    /// Override this method when using custom date fields.
    /// </exception>
    protected virtual string GetUpdatedUtcFieldPath()
    {
        if (HasDates)
            return _updatedUtcField!.Value;

        throw new RepositoryException(
            $"{GetType().Name} has HasDateTracking=true but does not implement IHaveDates. Override GetUpdatedUtcFieldPath() to return the Elasticsearch field path for your updated timestamp.");
    }

    /// <summary>
    /// Sets date properties on the document for Add, Save, and ActionPatch/JsonPatch-bulk operations.
    /// Override to handle custom date fields (e.g., <c>IHaveDateMetaData.MetaData.DateUpdatedUtc</c>).
    /// </summary>
    protected virtual void SetDocumentDates(T document, TimeProvider timeProvider)
    {
        if (document is IHaveDates datesDoc)
        {
            var utcNow = timeProvider.GetUtcNow().UtcDateTime;

            if (datesDoc.CreatedUtc == DateTime.MinValue || datesDoc.CreatedUtc > utcNow)
                datesDoc.CreatedUtc = utcNow;

            datesDoc.UpdatedUtc = utcNow;
        }
        else if (document is IHaveCreatedDate createdDoc)
        {
            var utcNow = timeProvider.GetUtcNow().UtcDateTime;

            if (createdDoc.CreatedUtc == DateTime.MinValue || createdDoc.CreatedUtc > utcNow)
                createdDoc.CreatedUtc = utcNow;
        }
    }

    /// <summary>
    /// Injects the updated timestamp into a <see cref="ScriptPatch"/> by appending a Painless assignment
    /// and adding the timestamp as a script parameter. The assignment only moves the stored timestamp forward,
    /// so a writer whose clock is behind cannot rewind it. Skips injection if the caller already provided
    /// the parameter (logged at Debug level).
    /// </summary>
    protected virtual ScriptPatch ApplyDateTracking(ScriptPatch script)
    {
        if (!HasDateTracking)
            return script;

        var fieldPath = GetUpdatedUtcFieldPath();
        var lastDotIndex = fieldPath.LastIndexOf('.');
        var paramKey = lastDotIndex >= 0 ? fieldPath[(lastDotIndex + 1)..] : fieldPath;

        if (script.Params is { } existingParams && existingParams.ContainsKey(paramKey))
        {
            _logger.LogDebug("Skipping automatic {FieldPath} injection; caller provided {ParamKey}", fieldPath, paramKey);
            return script;
        }

        var scriptSuffix = BuildDateTrackingScript(fieldPath, paramKey);
        var patchParams = script.Params is { } existing
            ? new Dictionary<string, object>(existing)
            : new Dictionary<string, object>();
        patchParams[paramKey] = ElasticIndex.Configuration.TimeProvider.GetUtcNow().UtcDateTime;

        // Date tracking is appended AFTER the user's script. This is safe for noop detection
        // because ES evaluates ctx.op after the entire script executes — if the user set
        // ctx.op = 'none', the write is skipped regardless of source modifications.
        return new ScriptPatch($"{script.Script} {scriptSuffix}") { Params = patchParams };
    }

    /// <summary>
    /// Injects the updated timestamp into a <see cref="PartialPatch"/> by adding the field to the
    /// serialized document. Skips injection if the caller already provided the field (logged at Debug level).
    /// </summary>
    protected virtual PartialPatch ApplyDateTracking(PartialPatch patch)
    {
        if (!HasDateTracking)
            return patch;

        var fieldPath = GetUpdatedUtcFieldPath();
        var serialized = _client.ElasticsearchClientSettings.SourceSerializer.SerializeToString(patch.Document);
        var partialDoc = JsonNode.Parse(serialized);

        if (partialDoc is not JsonObject partialObject)
            return patch;

        if (GetNestedJsonNode(partialObject, fieldPath) is not null)
        {
            _logger.LogDebug("Skipping automatic {FieldPath} injection; caller already provided it", fieldPath);
            return patch;
        }

        SetNestedJsonNodeValue(partialObject, fieldPath,
            JsonValue.Create(ElasticIndex.Configuration.TimeProvider.GetUtcNow().UtcDateTime));

        return new PartialPatch(ToDictionary(partialObject));
    }

    /// <summary>
    /// Sets the updated timestamp on a <see cref="JsonNode"/> document (used by single-doc JsonPatch).
    /// Supports nested dot-path fields.
    /// </summary>
    protected virtual void ApplyDateTracking(JsonNode target)
    {
        if (!HasDateTracking)
            return;

        var fieldPath = GetUpdatedUtcFieldPath();

        SetNestedJsonNodeValue(target, fieldPath,
            JsonValue.Create(ElasticIndex.Configuration.TimeProvider.GetUtcNow().UtcDateTime));
    }

    private static string BuildDateTrackingScript(string fieldPath, string paramKey)
    {
        // A missing parent object reads as null instead of throwing.
        var currentValuePath = $"ctx._source.{fieldPath.Replace(".", "?.")}";
        var assignment = BuildNestedAssignmentScript(fieldPath, paramKey);

        // Painless rejects a local that shadows one declared by the caller's script, so the locals use unlikely names.
        // A null, missing, or unparseable stored value is overwritten, matching the previous unconditional assignment.
        return $$"""
            def __foundatioUpdatedValue = {{currentValuePath}};
            boolean __foundatioSetUpdated = true;
            if (__foundatioUpdatedValue != null) {
              try {
                Instant __foundatioUpdated = __foundatioUpdatedValue instanceof Number
                  ? Instant.ofEpochMilli(((Number)__foundatioUpdatedValue).longValue())
                  : Instant.parse(__foundatioUpdatedValue.toString());
                __foundatioSetUpdated = __foundatioUpdated.isBefore(Instant.parse(params.{{paramKey}}.toString()));
              } catch (Exception __foundatioDateError) {}
            }
            if (__foundatioSetUpdated) {
              {{assignment}}
            }
            """;
    }

    private static string BuildNestedAssignmentScript(string fieldPath, string paramKey)
    {
        var dotIndex = fieldPath.IndexOf('.');
        if (dotIndex < 0)
            return $"ctx._source.{fieldPath} = params.{paramKey};";

        var sb = new System.Text.StringBuilder();
        var prefix = "ctx._source";
        var remaining = fieldPath.AsSpan();

        while (true)
        {
            dotIndex = remaining.IndexOf('.');
            if (dotIndex < 0)
                break;

            var segment = remaining[..dotIndex];
            sb.Append("if (").Append(prefix).Append('.').Append(segment)
              .Append(" == null) { ").Append(prefix).Append('.').Append(segment)
              .Append(" = [:]; } ");
            prefix = $"{prefix}.{segment}";
            remaining = remaining[(dotIndex + 1)..];
        }

        sb.Append(prefix).Append('.').Append(remaining)
          .Append(" = params.").Append(paramKey).Append(';');
        return sb.ToString();
    }

    private static JsonNode? GetNestedJsonNode(JsonNode? node, string dotPath)
    {
        var remaining = dotPath.AsSpan();

        while (remaining.Length > 0)
        {
            var dotIndex = remaining.IndexOf('.');
            var segment = dotIndex >= 0 ? remaining[..dotIndex] : remaining;

            if (node is not JsonObject obj)
                return null;

            node = obj[segment.ToString()];
            if (node is null)
                return null;

            remaining = dotIndex >= 0 ? remaining[(dotIndex + 1)..] : ReadOnlySpan<char>.Empty;
        }

        return node;
    }

    private static void SetNestedJsonNodeValue(JsonNode node, string dotPath, JsonNode value)
    {
        var remaining = dotPath.AsSpan();

        while (true)
        {
            var dotIndex = remaining.IndexOf('.');

            if (dotIndex < 0)
            {
                if (node is JsonObject leaf)
                    leaf[remaining.ToString()] = value;

                return;
            }

            var segment = remaining[..dotIndex].ToString();

            if (node is not JsonObject current)
                return;

            var next = current[segment];

            if (next is not JsonObject)
            {
                next = new JsonObject();
                current[segment] = next;
            }

            node = next;
            remaining = remaining[(dotIndex + 1)..];
        }
    }

    private static Dictionary<string, object> ToDictionary(JsonObject obj)
    {
        var dict = new Dictionary<string, object>(obj.Count);

        foreach (var property in obj)
            dict[property.Key] = ToValue(property.Value)!;

        return dict;
    }

    private static object? ToValue(JsonNode? node)
    {
        return node switch
        {
            JsonObject nested => ToDictionary(nested),
            JsonArray array => array.Select(ToValue).ToList(),
            JsonValue val => val.Deserialize<object>(),
            null => null,
            _ => node.Deserialize<object>()
        };
    }
}
