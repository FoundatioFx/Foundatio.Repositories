using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch;

public partial class ElasticReindexer
{
    /// <summary>
    /// Returns the name of the index holding <see cref="ReindexCompletion"/> records.
    /// </summary>
    /// <remarks>
    /// A single shared index rather than one per alias: it holds one small document per physical migration, so
    /// keeping it in one place keeps both the shard count and the lookup constant. It is deliberately not
    /// derived from the migrated index's name, so it is never swept up by the <c>{name}-v*</c> patterns used to
    /// enumerate and delete index versions, and it outlives cleanup of the source it describes.
    /// </remarks>
    public static string GetCompletionIndexName() => "foundatio-reindex-completions";

    /// <summary>Returns the stable key used to acknowledge a repeat delivery of the same migration.</summary>
    public static string GetCompletionId(ReindexWorkItem workItem)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        string identity = JsonSerializer.Serialize(new[] { workItem.Alias, workItem.OldIndex, workItem.NewIndex });
        return "v2-" + Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(identity))).ToLowerInvariant();
    }

    /// <summary>Fingerprints result-affecting copy options; throughput and cleanup options are excluded.</summary>
    internal static string GetTransformationFingerprint(ReindexWorkItem workItem)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        string contract = JsonSerializer.Serialize(new
        {
            Version = 2,
            Script = workItem.Script ?? String.Empty,
            TimestampField = workItem.TimestampField ?? String.Empty,
            StartUtc = workItem.StartUtc?.ToString("O", System.Globalization.CultureInfo.InvariantCulture),
            workItem.QuiesceSource
        });
        return Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(contract))).ToLowerInvariant();
    }

    private async Task DeleteOldIndexAsync(ReindexWorkItem workItem, Func<int, string?, Task> progressCallbackAsync, CancellationToken cancellationToken)
    {
        var deleteIndexResponse = await _client.Indices.DeleteAsync(Indices.Index(workItem.OldIndex),
            request => request.RequestConfiguration(config => SingleAttemptRequest.Configure(_client, config)), cancellationToken).AnyContext();
        _logger.LogRequest(deleteIndexResponse);

        if (deleteIndexResponse.IsValidResponse)
        {
            await progressCallbackAsync(99, $"Deleted index: {workItem.OldIndex}").AnyContext();
            return;
        }

        _logger.LogWarning("Failed to delete old index {OldIndex}: {Error}", workItem.OldIndex, deleteIndexResponse.ElasticsearchServerError);
        await progressCallbackAsync(99, $"Failed to delete old index {workItem.OldIndex}: {deleteIndexResponse.ElasticsearchServerError}").AnyContext();
    }

    private async Task<ReindexWorkItem> ResolvePhysicalSourceAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        var (index, aliases) = await ReadSourceAliasesAsync(workItem.OldIndex, cancellationToken).AnyContext();
        string canonical = CompatibilityIndexName.GetCanonicalName(index, workItem.Alias);
        if (!String.Equals(index, workItem.OldIndex, StringComparison.Ordinal)
            && (!String.Equals(canonical, workItem.OldIndex, StringComparison.Ordinal) || !aliases.HasCanonicalCompatibilityAlias(canonical)))
            throw new ReindexCompletionUnknownException(workItem.Alias, workItem.OldIndex, workItem.NewIndex,
                "the source name did not identify a physical index or its canonical compatibility alias");

        var physicalWorkItem = workItem with { OldIndex = index };
        EnsureNoCompatibilityRecovery(physicalWorkItem, aliases);
        return physicalWorkItem;
    }

    /// <summary>Reads the single physical source and its complete alias definitions.</summary>
    private async Task<(string Index, IReadOnlyDictionary<string, AliasDefinition> Aliases)> ReadSourceAliasesAsync(string index, CancellationToken cancellationToken)
    {
        var response = await _client.Indices.GetAliasAsync(Indices.Index(index), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogRequest(response);
        if (!response.IsValidResponse)
            throw new RepositoryException(response.GetErrorMessage($"Could not read source aliases for {index}"), response.OriginalException());
#if ELASTICSEARCH9
        var indices = response.Aliases;
#else
        var indices = response.Values;
#endif
        if (indices is null || indices.Count is not 1)
            throw new RepositoryException($"The alias response did not identify the exact source {index}");
        var entry = indices.First();
        if (entry.Value?.Aliases is null || entry.Value.Aliases.Any(a => a.Value is null))
            throw new RepositoryException($"Incomplete alias definitions for {index}; refusing to drop alias metadata");
        return (entry.Key.ToString(), entry.Value.Aliases.ToDictionary(a => a.Key, a => a.Value, StringComparer.Ordinal));
    }

    private static void EnsureNoCompatibilityRecovery(ReindexWorkItem workItem, IReadOnlyDictionary<string, AliasDefinition> aliases)
    {
        if (aliases.ContainsKey(ElasticIndexCompatibilityUpgrader.OwnershipAlias)
            || aliases.Keys.Any(CompatibilityCutoverReceipt.IsReserved))
            throw new ReindexCompletionUnknownException(workItem.Alias, workItem.OldIndex, workItem.NewIndex,
                "the source has unresolved Elasticsearch compatibility cutover state; recover that operation before starting a schema reindex");
    }

    /// <summary>
    /// Moves every alias on the old index across to the new one in a single atomic update, which is the
    /// point at which the new index starts serving traffic.
    /// </summary>
    /// <exception cref="ReindexIncompleteException">
    /// Alias promotion was not confirmed. The server may have applied it; inspect the actual alias state.
    /// </exception>
    private async Task<AliasPromotion> SwitchAliasesAsync(ReindexWorkItem workItem, ReindexProgress progress, int percent, CancellationToken cancellationToken, IndexWriteBlock? writeBlock = null)
    {
        var (physicalSource, aliases) = await ReadSourceAliasesAsync(workItem.OldIndex, cancellationToken).AnyContext();
        if (!String.Equals(physicalSource, workItem.OldIndex, StringComparison.Ordinal))
            throw new ReindexCompletionUnknownException(workItem.Alias, workItem.OldIndex, workItem.NewIndex,
                "the physical source no longer resolves to itself");
        EnsureNoCompatibilityRecovery(workItem, aliases);
        await EnsureDestinationNotServingTrafficAsync(workItem, cancellationToken).AnyContext();

        var aliasActions = new List<IndexUpdateAliasesAction>();
        string canonicalSource = CompatibilityIndexName.GetCanonicalName(physicalSource, workItem.Alias);
        foreach (var (alias, definition) in aliases)
        {
            // The version-specific alias continues to identify the old schema until that source is deleted.
            if (!String.Equals(canonicalSource, physicalSource, StringComparison.Ordinal)
                && String.Equals(alias, canonicalSource, StringComparison.Ordinal)
                && canonicalSource.StartsWith($"{workItem.Alias}-", StringComparison.Ordinal))
                continue;

            aliasActions.Add(new IndexUpdateAliasesAction { Remove = new RemoveAction { Alias = alias, Index = workItem.OldIndex, MustExist = true } });
            aliasActions.Add(new IndexUpdateAliasesAction { Add = CreateAddAction(alias, definition, workItem.NewIndex) });
        }

        if (!aliases.ContainsKey(workItem.Alias))
        {
            await EnsureSourceOwnsAliasAsync(workItem, cancellationToken).AnyContext();
            aliasActions.Add(new IndexUpdateAliasesAction { Add = CreateAddAction(workItem.Alias, new AliasDefinition(), workItem.NewIndex) });
        }

        // A retry can mistake a successful but unacknowledged cutover for a rejection by its source precondition.
        var dispatch = SingleAttemptRequest.Configure(_client, new RequestConfigurationDescriptor());
        var path = new EndpointPath(Elastic.Transport.HttpMethod.POST, "/_aliases");
        var body = PostData.Serializable(new UpdateAliasesRequest { Actions = aliasActions });
        string sourceUuid = await ReindexSafetyState.ReadIndexUuidAsync(_client, workItem.OldIndex, cancellationToken).AnyContext();
        string promotionId = ReindexSafetyState.GetId("promotion", workItem.Alias);
        var intent = new ReindexSafetyState.Entry("promotion", workItem.OldIndex, workItem.NewIndex, workItem.Alias, sourceUuid);

        cancellationToken.ThrowIfCancellationRequested();
        await ReindexSafetyState.WriteAsync(_client, promotionId, intent, true, cancellationToken).AnyContext();
        try
        {
            await progress.RenewLeaseAsync().AnyContext();
            cancellationToken.ThrowIfCancellationRequested();
        }
        catch
        {
            await ForgetPromotionIntentAsync(promotionId, intent.OwnerToken).AnyContext();
            throw;
        }
        writeBlock?.PreserveForCutover();

        var response = await _client.Transport.RequestAsync<StringResponse>(path, body, null, dispatch, CancellationToken.None).AnyContext();
        try
        {
            using var result = ReindexEvidence.Parse(response, "Updating aliases during reindex", CancellationToken.None);
            ReindexEvidence.Required(result.RootElement, "acknowledged", JsonValueKind.True);
            if (result.RootElement.TryGetProperty("errors", out var errors) && errors.ValueKind is not JsonValueKind.False)
                throw new RepositoryException("Elasticsearch reported incomplete alias actions.");
        }
        catch (RepositoryException ex)
        {
            _logger.LogWarning(ex, "Alias promotion was not confirmed (HTTP {StatusCode})", response.ApiCallDetails?.HttpStatusCode);
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                "alias promotion was not confirmed; inspect both indexes and their aliases before recovery");
        }

        progress.MarkPromoted();
        await progress.ReportAsync(percent, $"Updated aliases: {workItem.OldIndex} -> {workItem.NewIndex}").AnyContext();
        return new AliasPromotion(promotionId, intent.OwnerToken);
    }

    private sealed record AliasPromotion(string Id, string OwnerToken);

    private async Task ForgetPromotionIntentAsync(string id, string ownerToken)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await ReindexSafetyState.DeleteAsync(_client, id, ownerToken, timeout.Token).AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Alias promotion safety record {PromotionId} could not be removed.", id);
        }
    }

    /// <summary>
    /// Recreates an alias on the destination index, carrying its definition forward. Recreating a filtered
    /// alias without its filter would expose documents the alias was designed to hide, so the metadata is
    /// preserved rather than defaulted.
    /// </summary>
    private static AddAction CreateAddAction(string alias, AliasDefinition definition, string newIndex)
    {
        // Routing values need the null-safe conversion below because Routing's implicit conversion only
        // accepts a non-null string, unlike the other metadata which is nullable end to end.
        return new AddAction
        {
            Alias = alias,
            Index = newIndex,
            Filter = definition.Filter,
            IsHidden = definition.IsHidden,
            IsWriteIndex = definition.IsWriteIndex,
            IndexRouting = ToRouting(definition.IndexRouting),
            SearchRouting = ToRouting(definition.SearchRouting),
            Routing = ToRouting(definition.Routing)
        };

        static Routing? ToRouting(string? value) => value is null ? null : new Routing(value);
    }

    /// <summary>
    /// Reads the destination index's UUID, which identifies one physical generation of that index name.
    /// </summary>
    private async Task<string?> TryGetIndexUuidAsync(string index, CancellationToken cancellationToken)
    {
        var response = await _client.Indices.GetSettingsAsync((Indices)index, cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        _logger.LogRequest(response);
        if (response.ApiCallDetails?.HttpStatusCode is 404)
            return null;
        if (!response.IsValidResponse || response.Settings is null || response.Settings.Count is not 1)
            throw new RepositoryException($"Could not establish the exact index generation for {index}; refusing to infer missing completion evidence");
        var entry = response.Settings.First();
        string? uuid = entry.Value.Settings?.Index?.Uuid;
        if (!String.Equals(entry.Key, index) || String.IsNullOrEmpty(uuid))
            throw new RepositoryException($"The settings did not establish the exact index generation for {index}");
        return uuid;
    }

    /// <summary>
    /// Creates the completion-record index if it does not exist.
    /// </summary>
    /// <remarks>
    /// Mapped strictly so a shape change surfaces as a rejected write rather than as a record that silently
    /// fails to match later. Every field is a keyword because the record is only ever fetched by id.
    /// </remarks>
    private async Task<bool> EnsureCompletionIndexAsync(CancellationToken cancellationToken)
    {
        string index = GetCompletionIndexName();
        var existsResponse = await _client.Indices.ExistsAsync(index, cancellationToken).AnyContext();
        _logger.LogRequest(existsResponse);

        if (existsResponse.ApiCallDetails.HasSuccessfulStatusCode && existsResponse.Exists)
            return true;

        if (!existsResponse.ApiCallDetails.HasSuccessfulStatusCode && existsResponse.ApiCallDetails.HttpStatusCode is not 404)
        {
            _logger.LogErrorRequest(existsResponse, "Error checking if the reindex completion index exists");
            return false;
        }

        var createResponse = await _client.Indices.CreateAsync(index, d => d
            .Settings(s => s.NumberOfShards(1))
            .Mappings(md => md
                .Dynamic(DynamicMapping.Strict)
                .Properties<object>(p => p
                    .Keyword("alias")
                    .Keyword("source_index")
                    .Keyword("destination_index")
                    .Keyword("destination_uuid")
                    .Keyword("transformation")
                    .Date("completed_utc"))), cancellationToken).AnyContext();

        // A concurrent reindex may have created it between the check and the create.
        if (createResponse.IsValidResponse || createResponse.ElasticsearchServerError?.Error?.Type is "resource_already_exists_exception")
        {
            _logger.LogRequest(createResponse);
            return true;
        }

        _logger.LogErrorRequest(createResponse, "Unable to create the reindex completion index");
        return false;
    }

    /// <summary>
    /// Records that this migration finished, and refuses to continue if that record cannot be persisted.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called only after the copy's own accounting confirmed completion, and before the queue item is
    /// acknowledged or the source is deleted. If the record cannot be written the migration is <em>not</em>
    /// reported as successful: without it, a redelivery has no way to distinguish this destination from one
    /// promoted by a failed attempt, and would be forced to treat a finished migration as an unknown outcome.
    /// </para>
    /// <para>
    /// The write is idempotent - same id, same content - so a retry after an ambiguous response overwrites
    /// rather than duplicating. An ambiguous response is resolved by reading the record back and checking it
    /// matches, rather than assuming either outcome.
    /// </para>
    /// </remarks>
    private async Task RecordCompletionAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        if (!await EnsureCompletionIndexAsync(cancellationToken).AnyContext())
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                "the copy finished but its completion could not be recorded, because the completion index could not be created");

        string? destinationUuid = await TryGetIndexUuidAsync(workItem.NewIndex, cancellationToken).AnyContext();
        if (String.IsNullOrEmpty(destinationUuid))
            throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                $"the copy finished but its completion could not be recorded, because the uuid of {workItem.NewIndex} could not be read");

        var completion = new ReindexCompletion
        {
            Alias = workItem.Alias,
            SourceIndex = workItem.OldIndex,
            DestinationIndex = workItem.NewIndex,
            DestinationUuid = destinationUuid,
            Transformation = GetTransformationFingerprint(workItem),
            CompletedUtc = _timeProvider.GetUtcNow().UtcDateTime
        };

        string id = GetCompletionId(workItem);
        var indexResponse = await _client.IndexAsync(completion, i => i
            .Index(GetCompletionIndexName())
            .Id(id)
            .Refresh(Refresh.True), cancellationToken).AnyContext();

        if (indexResponse.IsValidResponse)
        {
            _logger.LogRequest(indexResponse);
            return;
        }

        // The write may still have landed, so this is resolved by reading the exact record back rather than by
        // assuming it failed and rerunning the migration.
        _logger.LogWarning("The completion record write for {OldIndex} -> {NewIndex} returned an ambiguous response, verifying: {Error}",
            workItem.OldIndex, workItem.NewIndex, indexResponse.GetErrorMessage("Index failed"));

        if (await TryReadCompletionAsync(workItem, destinationUuid, cancellationToken).AnyContext())
            return;

        throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
            "the copy finished but its completion could not be recorded, so a later attempt could not tell this destination apart from one promoted by a failed attempt");
    }

    /// <summary>
    /// Returns whether a completion record exists that vouches for exactly this migration.
    /// </summary>
    /// <remarks>
    /// A record only counts when it matches this migration's identity, the destination's current uuid, and the
    /// transformation. A mismatch on any of those means the record describes a different generation or a
    /// different copy, and is treated as no evidence at all.
    /// </remarks>
    private async Task<bool> TryReadCompletionAsync(ReindexWorkItem workItem, string destinationUuid, CancellationToken cancellationToken)
    {
        var response = await _client.GetAsync<ReindexCompletion>(GetCompletionId(workItem),
            d => d.Index(GetCompletionIndexName()), cancellationToken).AnyContext();

        cancellationToken.ThrowIfCancellationRequested();
        if (!response.IsValidResponse && response.ApiCallDetails.HttpStatusCode is not 404)
            throw new RepositoryException(response.GetErrorMessage("Could not read completion evidence; refusing to infer that this migration may be replayed"), response.OriginalException());

        if (!response.Found || response.Source is null)
            return false;

        var completion = response.Source;
        if (!String.Equals(completion.Alias, workItem.Alias, StringComparison.Ordinal)
            || !String.Equals(completion.SourceIndex, workItem.OldIndex, StringComparison.Ordinal)
            || !String.Equals(completion.DestinationIndex, workItem.NewIndex, StringComparison.Ordinal))
            return false;
        if (!String.Equals(completion.DestinationUuid, destinationUuid, StringComparison.Ordinal))
        {
            _logger.LogWarning("The completion record for {NewIndex} names uuid {RecordedUuid}, but the index now has uuid {CurrentUuid}, so it describes an index generation that no longer exists.",
                workItem.NewIndex, completion.DestinationUuid, destinationUuid);
            return false;
        }

        string transformation = GetTransformationFingerprint(workItem);
        if (!String.Equals(completion.Transformation, transformation, StringComparison.Ordinal))
        {
            _logger.LogWarning("The completion record for {NewIndex} was written for a different transformation, so it does not vouch for this reindex.", workItem.NewIndex);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Returns whether this migration has trustworthy evidence of completion.
    /// </summary>
    internal async Task<bool> HasCompletionEvidenceAsync(ReindexWorkItem workItem, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workItem);

        string? destinationUuid = await TryGetIndexUuidAsync(workItem.NewIndex, cancellationToken).AnyContext();
        if (String.IsNullOrEmpty(destinationUuid))
            return false;

        return await TryReadCompletionAsync(workItem, destinationUuid, cancellationToken).AnyContext();
    }

    /// <summary>Prevents an unrecorded stale migration from moving an alias backwards after a newer cutover.</summary>
    private async Task EnsureSourceOwnsAliasAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        var response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.GET,
            $"/_alias/{Uri.EscapeDataString(workItem.Alias)}", cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        if (response.ApiCallDetails?.HttpStatusCode is 404)
            return;
        using var document = ReindexEvidence.Parse(response, "Checking source alias ownership", cancellationToken);
        var root = document.RootElement;
        if (!root.TryGetProperty(workItem.OldIndex, out var source)
            || !ReindexEvidence.Required(source, "aliases", JsonValueKind.Object).TryGetProperty(workItem.Alias, out var alias)
            || alias.ValueKind is not JsonValueKind.Object)
            throw new ReindexCompletionUnknownException(workItem.Alias, workItem.OldIndex, workItem.NewIndex,
                "the alias exists but no longer belongs to this physical source; refusing a stale migration");
    }

    /// <summary>The migration owns only an unpromoted destination; unknown aliases are never disposable.</summary>
    private async Task EnsureDestinationNotServingTrafficAsync(ReindexWorkItem workItem, CancellationToken cancellationToken)
    {
        var response = await _client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.GET,
            $"/{Uri.EscapeDataString(workItem.NewIndex)}/_alias", cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();
        if (response.ApiCallDetails?.HttpStatusCode is 404)
            return;
        using var document = ReindexEvidence.Parse(response, "Checking destination ownership", cancellationToken);
        var root = document.RootElement;
        var entry = ReindexEvidence.Required(root, workItem.NewIndex, JsonValueKind.Object);
        var aliases = ReindexEvidence.Required(entry, "aliases", JsonValueKind.Object);
        if (root.EnumerateObject().Count() is not 1 || aliases.EnumerateObject().Any())
            throw new ReindexCompletionUnknownException(workItem.Alias, workItem.OldIndex, workItem.NewIndex,
                "the destination is already aliased without matching completion evidence; refusing to recopy live data");
    }
}
