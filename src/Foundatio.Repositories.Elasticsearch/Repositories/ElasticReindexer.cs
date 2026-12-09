using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Lock;
using Foundatio.Repositories.Elasticsearch.Jobs;
using Foundatio.Repositories.Extensions;
using Foundatio.Resilience;
using Foundatio.Serializer;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Repositories.Elasticsearch;

public partial class ElasticReindexer
{
    internal const string ErrorIndexOwnershipAlias = ".foundatio-reindex-error";
    private readonly ElasticsearchClient _client;
    private readonly ITextSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;

    /// <summary>
    /// Returns the distributed lock resource name for serializing reindex operations on the given alias.
    /// </summary>
    public static string GetLockName(string alias)
    {
        ArgumentException.ThrowIfNullOrEmpty(alias);

        return String.Concat("reindex:", alias);
    }

    /// <summary>
    /// Returns the name of the index that captures documents which failed to copy, so callers can find and
    /// replay them. See <see cref="ReindexFailure"/> for the shape of the captured records.
    /// </summary>
    public static string GetFailureIndexName(string index)
    {
        ArgumentException.ThrowIfNullOrEmpty(index);

        return String.Concat(index, "-error");
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, ILogger? logger = null) : this(client, serializer, TimeProvider.System, logger)
    {
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, TimeProvider timeProvider, ILogger? logger = null) : this(client, serializer, timeProvider ?? TimeProvider.System, new ResiliencePolicyProvider(), logger ?? NullLogger.Instance)
    {
    }

    public ElasticReindexer(ElasticsearchClient client, ITextSerializer serializer, TimeProvider timeProvider, IResiliencePolicyProvider resiliencePolicyProvider, ILogger? logger = null)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger.Instance;
    }

    /// <summary>
    /// Copies documents from the old index to the new one and moves the aliases across.
    /// </summary>
    /// <param name="workItem">Describes the source, destination, alias, and copy options.</param>
    /// <param name="progressCallbackAsync">Invoked with a percentage and a status message.</param>
    public Task ReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task>? progressCallbackAsync)
        => ReindexAsync(workItem, progressCallbackAsync, CancellationToken.None);

    /// <summary>Copies and promotes an index with cancellation before its irreversible cutover boundary.</summary>
    /// <remarks>After alias promotion is acknowledged, failures in the progress callback are logged while reconciliation continues.</remarks>
    public Task ReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task>? progressCallbackAsync = null, CancellationToken cancellationToken = default)
        => ReindexAsync(workItem, progressCallbackAsync, null, cancellationToken);

    internal async Task ReindexAsync(ReindexWorkItem workItem, Func<int, string?, Task>? observer, ILock? lease, CancellationToken cancellationToken, bool renewLeaseOnProgress = true)
    {
        ArgumentNullException.ThrowIfNull(workItem);

        if (String.IsNullOrEmpty(workItem.OldIndex))
            throw new ArgumentNullException(nameof(workItem.OldIndex));

        if (String.IsNullOrEmpty(workItem.NewIndex))
            throw new ArgumentNullException(nameof(workItem.NewIndex));

        // Validated alongside the indexes because the alias is what the cutover moves. Without it there is
        // nothing to switch, so a blank alias would copy every document and then silently skip the promotion,
        // leaving traffic on the old index while reporting a complete reindex.
        if (String.IsNullOrEmpty(workItem.Alias))
            throw new ArgumentNullException(nameof(workItem.Alias));

        if (workItem.ReindexBatchSize is <= 0)
            throw new ArgumentOutOfRangeException(nameof(workItem.ReindexBatchSize), workItem.ReindexBatchSize, "Must be greater than zero when specified.");

        // Checked explicitly (rather than a `float.NaN` constant pattern) so the intent - and the fact
        // that infinities are rejected alongside NaN - is obvious without knowing pattern-matching's
        // NaN semantics. `<= 0` alone wouldn't catch +Infinity, since +Infinity > 0.
        if (workItem.ReindexRequestsPerSecond is float requestsPerSecond && (requestsPerSecond <= 0 || float.IsNaN(requestsPerSecond) || float.IsInfinity(requestsPerSecond)))
            throw new ArgumentOutOfRangeException(nameof(workItem.ReindexRequestsPerSecond), workItem.ReindexRequestsPerSecond, "Must be a positive, finite number when specified.");

        var progress = new ReindexProgress(observer, lease, renewLeaseOnProgress, _logger);
        Func<int, string?, Task> progressCallbackAsync = progress.ReportAsync;

        using var _ = _logger.BeginScope(new Dictionary<string, object>
        {
            [nameof(workItem.OldIndex)] = workItem.OldIndex,
            [nameof(workItem.NewIndex)] = workItem.NewIndex,
            [nameof(workItem.Alias)] = workItem.Alias
        });

        _logger.LogInformation("Received reindex work item for {OldIndex} -> {NewIndex}", workItem.OldIndex, workItem.NewIndex);
        var startTime = _timeProvider.GetUtcNow().UtcDateTime.AddSeconds(-1);
        await progressCallbackAsync(0, "Starting reindex...").AnyContext();

        var requestedWorkItem = workItem;
        cancellationToken.ThrowIfCancellationRequested();
        if (workItem.QuiesceSource && workItem.StartUtc.HasValue)
            throw new ArgumentException("Quiesced promotion requires a full source copy; StartUtc is not supported.", nameof(workItem));
        if (workItem.OldIndex != workItem.NewIndex)
        {
            if (await HasCompletionEvidenceAsync(workItem, cancellationToken).AnyContext())
            {
                await progressCallbackAsync(100, "Already reindexed").AnyContext();
                return;
            }
            await ReindexSafetyState.EnsureNoPendingPromotionAsync(_client, workItem.Alias, cancellationToken).AnyContext();
            workItem = await ResolvePhysicalSourceAsync(workItem, cancellationToken).AnyContext();
            await EnsureSourceOwnsAliasAsync(workItem, cancellationToken).AnyContext();
            await EnsureDestinationNotServingTrafficAsync(workItem, cancellationToken).AnyContext();
            await IndexWriteBlock.RecoverAsync(_client, workItem, _logger, cancellationToken).AnyContext();
        }

        // Determined before the copy so an unsupported configuration is refused cheaply rather than after an
        // expensive copy. This is a per-shard stats read, not a scan.
        var catchUpPlan = await PlanCatchUpAsync(workItem, cancellationToken).AnyContext();

        var firstPassResult = await InternalReindexAsync(workItem, progressCallbackAsync, 0, 90, workItem.StartUtc, cancellationToken).AnyContext();
        EnsureCopyCompleted(workItem, firstPassResult);

        await progressCallbackAsync(91, $"Total: {firstPassResult.Total:N0} Completed: {firstPassResult.Completed:N0}").AnyContext();

        var (countsVerified, promotion) = workItem.QuiesceSource && !String.Equals(workItem.OldIndex, workItem.NewIndex, StringComparison.Ordinal)
            ? await ReconcileThenPromoteAsync(workItem, progress, catchUpPlan, cancellationToken).AnyContext()
            : await PromoteThenReconcileAsync(workItem, progress, catchUpPlan, startTime, cancellationToken).AnyContext();

        // Recorded here because every step that can fail the migration has now succeeded, and deliberately
        // before the queue item is acknowledged and before the source is deleted. Writing it any earlier would
        // make it evidence of a migration still in progress; writing it after cleanup would leave a finished
        // migration indistinguishable from one that failed after the cutover.
        if (promotion is not null)
        {
            using var completionTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            // Use the queued identity for redelivery even when cleanup deletes its canonical source alias.
            await RecordCompletionAsync(requestedWorkItem, completionTimeout.Token).AnyContext();
            await ForgetPromotionIntentAsync(promotion.Id, promotion.OwnerToken).AnyContext();
        }

        // Cleanup is deliberately after the completion record and is not allowed to undo it: deleting the
        // source is an optimization, and a failure there must not send a finished migration back to copying.
        if (countsVerified && workItem.DeleteOld && promotion is not null)
        {
            await progress.RenewLeaseAsync().AnyContext();
            await DeleteOldIndexAsync(workItem, progressCallbackAsync, cancellationToken).AnyContext();
        }

        await progressCallbackAsync(100, "Reindex complete").AnyContext();
    }

    /// <summary>
    /// The historical ordering: promote the alias, then reconcile. Retained as the default because the
    /// alternative blocks writes to the source.
    /// </summary>
    /// <remarks>
    /// Everything reconciled here happens after traffic has already moved, so live writes and the catch-up pass
    /// can interfere. See <see cref="ReindexWorkItem.QuiesceSource"/> for what that costs and
    /// <see cref="VerifyDocumentCountsAsync"/> for why verification cannot fail the migration in this ordering.
    /// </remarks>
    private async Task<(bool CountsVerified, AliasPromotion? Promotion)> PromoteThenReconcileAsync(ReindexWorkItem workItem, ReindexProgress progress, CatchUpPlan catchUpPlan, DateTime startTime, CancellationToken cancellationToken)
    {
        Func<int, string?, Task> progressCallbackAsync = progress.ReportAsync;
        // Enforced BEFORE any alias changes. When the catch-up pass cannot run, the only way to keep the
        // promise the cutover implies is to not make it: if the source changed during the copy, those changes
        // cannot be found again, so promoting the destination would silently serve an incomplete index. This
        // deliberately runs pre-Switch - turning the old post-cutover warning into a post-cutover exception
        // would report the failure without preventing it, since the alias has already moved.
        var checkpoint = await EnsureCatchUpPossibleAsync(workItem, catchUpPlan, startTime, progressCallbackAsync, cancellationToken).AnyContext();

        AliasPromotion? promotion = null;
        if (!String.Equals(workItem.OldIndex, workItem.NewIndex, StringComparison.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Once promotion begins, its outcome may be ambiguous. Finish required reconciliation independently
            // of host shutdown; the no-progress watchdog still bounds stalled server tasks.
            promotion = await SwitchAliasesAsync(workItem, progress, 92, cancellationToken).AnyContext();
            cancellationToken = CancellationToken.None;
        }

        if (catchUpPlan.CanCatchUp)
            await RunCatchUpPassAsync(workItem, progressCallbackAsync, startTime, 93, 96, cancellationToken).AnyContext();

        if (checkpoint is not null)
        {
            var afterPromotion = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
            if (afterPromotion is null || !checkpoint.Matches(afterPromotion))
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex,
                    "source changes across alias promotion could not be reconciled; the source was retained for inspection");
        }

        // Verify the destination isn't short of the source on every reindex, not only when the old index
        // happens to be scheduled for deletion - the shortfall gate used to live inside the delete branch, so
        // a DeleteOld = false reindex was never checked at all.
        bool countsVerified = await VerifyDocumentCountsAsync(workItem, progressCallbackAsync, cancellationToken).AnyContext();
        return (countsVerified, promotion);
    }

    /// <summary>
    /// After the live first pass, block and drain source writes, perform a full final copy and deletion
    /// reconciliation, then verify unchanged per-primary checkpoints and exact output counts before promotion.
    /// </summary>
    /// <remarks>The source stays blocked after dispatch, including when the cutover outcome is unknown.</remarks>
    private async Task<(bool CountsVerified, AliasPromotion? Promotion)> ReconcileThenPromoteAsync(ReindexWorkItem workItem, ReindexProgress progress, CatchUpPlan catchUpPlan, CancellationToken cancellationToken)
    {
        Func<int, string?, Task> progressCallbackAsync = progress.ReportAsync;
        var writeBlock = await IndexWriteBlock.ApplyAsync(_client, workItem, _logger, cancellationToken).AnyContext();
        try
        {
            await progressCallbackAsync(92, $"Blocked writes to {workItem.OldIndex} to reconcile the copy").AnyContext();

            var checkpoint = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
            if (checkpoint is null)
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "blocked source checkpoints could not be read");
            var finalPass = await ConvergeCatchUpAsync(workItem, progressCallbackAsync, catchUpPlan, cancellationToken).AnyContext();

            await ReconcileDeletesAsync(workItem, progressCallbackAsync, cancellationToken).AnyContext();

            await EnsureDocumentCountsMatchAsync(workItem, finalPass, progressCallbackAsync, cancellationToken).AnyContext();
            var finalCheckpoint = await TryGetSourceCheckpointAsync(workItem.OldIndex, cancellationToken).AnyContext();
            if (finalCheckpoint is null || !checkpoint.Matches(finalCheckpoint))
                throw new ReindexIncompleteException(workItem.OldIndex, workItem.NewIndex, "source changed while the write block should have been held");
            cancellationToken.ThrowIfCancellationRequested();

            var promotion = await SwitchAliasesAsync(workItem, progress, 99, cancellationToken, writeBlock).AnyContext();
            await writeBlock.ForgetAcknowledgedCutoverAsync().AnyContext();

            return (true, promotion);
        }
        finally
        {
            await writeBlock.DisposeAsync().AnyContext();
        }
    }

    private sealed class ReindexProgress(Func<int, string?, Task>? observer, ILock? lease, bool renewLeaseOnProgress, ILogger logger)
    {
        private bool _promoted;

        public void MarkPromoted() => _promoted = true;

        public Task RenewLeaseAsync() => lease?.RenewAsync() ?? Task.CompletedTask;

        public async Task ReportAsync(int percent, string? message)
        {
            if (renewLeaseOnProgress)
                await RenewLeaseAsync().AnyContext();

            if (observer is null)
            {
                logger.LogInformation("Reindex Progress {Progress:F1}%: {Message}", percent, message);
                return;
            }

            try
            {
                await observer(percent, message).AnyContext();
            }
            catch (Exception ex) when (_promoted)
            {
                logger.LogWarning(ex, "Reindex progress observer failed at {Progress:F1}% after alias promotion", percent);
            }
        }
    }
}
