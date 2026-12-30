using System;

namespace Foundatio.Repositories.Elasticsearch.Jobs;

public record ReindexWorkItem
{
    /// <summary>The name of the index to copy from. It must be a single index, not an alias.</summary>
    public required string OldIndex { get; init; }

    /// <summary>The name of the index to copy to. It must be a single index that exists, not an alias.</summary>
    public required string NewIndex { get; init; }

    public required string Alias { get; init; }
    public string? Script { get; init; }
    public bool DeleteOld { get; set; }
    public string? TimestampField { get; init; }

    /// <summary>
    /// Only copies documents that changed since this time, according to <see cref="TimestampField"/>. Defaults to null, which copies all of them.
    /// </summary>
    /// <remarks>
    /// The old index is never deleted, because older documents may be missing from the new one. If the alias has already moved,
    /// this still copies and replaces newer documents in the new index.
    /// </remarks>
    public DateTime? StartUtc { get; init; }

    /// <summary>
    /// The number of documents Elasticsearch reads and writes per internal bulk batch while reindexing.
    /// Defaults to null, which uses the Elasticsearch reindex API default of 1000. Lower this if reindexing
    /// large documents triggers "rejected execution of coordinating operation" errors from indexing pressure limits.
    /// Must be greater than zero when specified - <see cref="ElasticReindexer.ReindexAsync"/> throws
    /// <see cref="ArgumentOutOfRangeException"/> otherwise.
    /// </summary>
    public int? ReindexBatchSize { get; init; }

    /// <summary>
    /// Throttles the reindex to approximately this many documents per second. Defaults to null, which uses
    /// the Elasticsearch reindex API default of unlimited. Combine with <see cref="ReindexBatchSize"/> to
    /// reduce load on a cluster that is rejecting reindex requests due to indexing pressure limits.
    /// Must be a positive, finite number when specified - <see cref="ElasticReindexer.ReindexAsync"/> throws
    /// <see cref="ArgumentOutOfRangeException"/> for zero, negative, <c>NaN</c>, or infinite values.
    /// </summary>
    /// <remarks>
    /// Setting this low enough that Elasticsearch's inter-batch pause (<see cref="ReindexBatchSize"/> divided
    /// by this value) exceeds the reindex's no-progress stall timeout (10 minutes by default) automatically
    /// extends that timeout, so an intentionally slow, throttled reindex isn't mistaken for a stalled one and
    /// cancelled. See <see cref="ElasticReindexer.GetNoProgressTimeout"/>.
    /// The last changes are copied without this limit, because Elasticsearch refuses writes to the old index until then.
    /// </remarks>
    public float? ReindexRequestsPerSecond { get; init; }

    /// <summary>
    /// Stops the reindex with a <see cref="ReindexIncompleteException"/> before it copies anything if <see cref="NewIndex"/>
    /// already holds documents. Defaults to false. Ignored when <see cref="StartUtc"/> is set, because the new index then
    /// holds the documents of an earlier copy.
    /// </summary>
    public bool RequireEmptyIndex { get; init; }
}
