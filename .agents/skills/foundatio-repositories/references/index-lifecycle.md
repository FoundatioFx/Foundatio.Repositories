# Foundatio.Repositories -- Index Lifecycle

> Applies to: All versions. Code examples use v8+ syntax. For v7 mapping syntax see [patterns-v7.md](patterns-v7.md).

Full documentation: https://github.com/FoundatioFx/Foundatio.Repositories/blob/main/docs/guide/index-management.md

## Index Types

| Type | Use Case | Naming | Key Properties |
| --- | --- | --- | --- |
| `Index<T>` | Simple entities, single index | `employees` | `BulkBatchSize`, `ReindexBatchSize`, `ReindexRequestsPerSecond` |
| `VersionedIndex<T>` | Evolving schemas, automatic reindex | `employees-v2` + `employees` alias | `Version`, `DiscardIndexesOnReindex` |
| `DailyIndex<T>` | High-volume time-series, short retention | `logs-v1-2024.01.15` + `logs` alias | `MaxIndexAge`, `DiscardExpiredIndexes` |
| `MonthlyIndex<T>` | Lower-volume time-series, longer retention | `audit-v1-2024.01` + `audit` alias | `MaxIndexAge`, `DiscardExpiredIndexes` |

### Index&lt;T&gt;

```csharp
public sealed class EmployeeIndex : Index<Employee>
{
    public EmployeeIndex(IElasticConfiguration configuration)
        : base(configuration, "employees") { }

    public override void ConfigureIndexMapping(TypeMappingDescriptor<Employee> map)
    {
        map
            .Dynamic(DynamicMapping.False)
            .Properties(p => p
                .SetupDefaults()
                .Keyword(e => e.CompanyId)
                .Text(e => e.Name, t => t.AddKeywordAndSortFields())
            );
    }
}
```

### VersionedIndex&lt;T&gt;

```csharp
public sealed class EmployeeIndex : VersionedIndex<Employee>
{
    public EmployeeIndex(IElasticConfiguration configuration)
        : base(configuration, "employees", version: 2) { }

    public override void ConfigureIndexMapping(TypeMappingDescriptor<Employee> map)
    {
        map
            .Dynamic(DynamicMapping.False)
            .Properties(p => p
                .SetupDefaults()
                .Keyword(e => e.CompanyId)
                .Text(e => e.Name, t => t.AddKeywordAndSortFields())
                .Keyword(e => e.Department)  // Added in v2
            );
    }
}
```

Index naming: v1 = `employees-v1`, v2 = `employees-v2`. Alias `employees` always points to current version.

### DailyIndex&lt;T&gt;

```csharp
public sealed class LogEventIndex : DailyIndex<LogEvent>
{
    public LogEventIndex(IElasticConfiguration configuration)
        : base(configuration, "logs", version: 1)
    {
        MaxIndexAge = TimeSpan.FromDays(90);
        DiscardExpiredIndexes = true;
    }

    public override void ConfigureIndexMapping(TypeMappingDescriptor<LogEvent> map)
    {
        map
            .Dynamic(DynamicMapping.False)
            .Properties(p => p
                .SetupDefaults()
                .Keyword(e => e.Level)
                .Text(e => e.Message)
            );
    }
}
```

Index naming: `logs-v1-2024.01.15`. Alias `logs` covers all partitions.

### MonthlyIndex&lt;T&gt;

```csharp
public sealed class AuditLogIndex : MonthlyIndex<AuditLog>
{
    public AuditLogIndex(IElasticConfiguration configuration)
        : base(configuration, "audit", version: 1)
    {
        MaxIndexAge = TimeSpan.FromDays(365);
        DiscardExpiredIndexes = true;
    }
}
```

Index naming: `audit-v1-2024.01`.

## How Time-Series Routing Works

`DailyIndex`/`MonthlyIndex` keep **one** physical index per period (day/month) — not parallel copies of the same data. Two copies of a period only coexist transiently during a version reindex (`logs-v1-2024.01.15` → `logs-v2-2024.01.15`), then the old is dropped when `DiscardIndexesOnReindex` is `true` (default). Retention deletes aged-out periods one index at a time.

### Three naming layers

| Layer | Example | Purpose |
|---|---|---|
| Physical index | `logs-v1-2024.01.15` | Actual index on disk (version encoded) |
| Dated alias | `logs-2024.01.15` | Current version's index for one period; target for single-doc routing |
| Umbrella alias | `logs` | All current, non-expired indexes; target for cross-period queries |
| Windowed alias | `logs-last-7-days` | Indexes within a rolling window (`AddAlias(name, maxAge)`) |

Single-doc read/write routing targets the **unversioned dated alias**, so the physical version can change (via reindex) without changing how documents are addressed.

### Picking the index at write time

`GetIndex(target)` derives the destination from the document's date, resolved in order (`_getDocumentDateUtc`):

1. ObjectId creation time embedded in the id (`CreateDocumentId` encodes the date into the id).
2. `CreatedUtc` if the model implements `IHaveCreatedDate`.
3. A custom `getDocumentDateUtc` delegate passed to the constructor.

`EnsureIndexAsync` then creates the physical index for that period if missing and attaches the dated, umbrella, and matching windowed aliases in one call. The `MaxIndexAge` check runs **first** — writing to a date already past `MaxIndexAge` throws `ArgumentException: Index max age exceeded`. Bulk writes are grouped by resolved index (one write per period).

### Resolving the index at read time

- **Single-doc lookups** (`GetByIdAsync`, `ExistsAsync`, id-based patch/remove) parse the ObjectId back into its date and route to **one** dated alias. If not found and `HasMultipleIndexes`, they fall back to a query across the umbrella alias.
- **Queries** (`FindAsync`, `CountAsync`, `PatchAllAsync`, `RemoveAllAsync`) resolve indexes via `GetIndexesByQuery`: explicit `.Index("name")`, or `.Index(start, end)` expanded to dated aliases (partition pruning), else the umbrella alias (also the [large-range fallback](#large-range-fallback)).

> Full explanation with lifecycle diagrams: `docs/guide/index-management.md` → "How Time-Series Indexes Work".

## Schema Versioning

Lifecycle operations resolve a `reindexed-v{major}-` replacement through its canonical alias. Preserve that alias during retention, mapping lookup, and later schema migrations. Registered siblings reserve both requested and resolved physical names during deletion. A plain alias matching the configured name can delete a native or exact `{name}-v{version}` backing index. Unrelated backing indexes are preserved.

Use `IIndexCompatibility.GetIndexCompatibilityAsync` for an explicit, read-only inventory of Elasticsearch creation versions. It reads the server version and fetches settings and aliases once per configured index, including retained and expired partitions. Schema versions and Elasticsearch creation versions are independent. See [the compatibility preflight](../../../../docs/guide/index-management.md#inspect-elasticsearch-index-compatibility).

### How Versioned Indexes Work

1. Each version creates a separate index (`employees-v1`, `employees-v2`)
2. An alias (`employees`) always points to the current version
3. When you increment the version, data is migrated via reindex — but that reindex must be explicitly triggered; nothing runs it automatically (see "What triggers it" below)

### Version Upgrade Process

The upgrade itself is always these 6 steps, whether triggered directly or via the queue (see "What triggers it" below for which to use):

1. New index created (`employees-v2`) with new mapping
2. Elasticsearch reindex API copies data from v1 to v2
3. Reindex scripts transform data during migration
4. Alias atomically switched from v1 to v2
5. Source and destination document counts compared — **always**, not only when deleting
6. Old index deleted (if `DiscardIndexesOnReindex = true` and the counts checked out)

**A copy that cannot be confirmed fails rather than reporting quiet success** (see "Reindex failure is never silent" below). Do not infer rollback or retry permission from the exception: alias requests and callbacks can fail after promotion. Inspect exact aliases and durable task/block/completion state; only a permitted replay copies from the beginning. Recovery may need a fresh destination built from authoritative application data.

**Prefer `configuration.ReindexAsync()` / `index.ReindexAsync()` to run this directly** — see "What triggers it" below; `ConfigureIndexesAsync()`'s default only enqueues a work item and throws if no queue is configured.

### Version Upgrades for Time-Series Indexes (Daily/Monthly)

`DailyIndex`/`MonthlyIndex` migrate **one dated partition at a time**, oldest → newest. Each partition's old index is deleted as the *final step of that partition's own reindex*, before the next partition starts — it never duplicates all partitions then bulk-deletes the originals. Peak extra disk = ~one partition, not the whole dataset.

> **Trigger explicitly with `configuration.ReindexAsync()` or `index.ReindexAsync()`.** Unlike a single `VersionedIndex<T>`, time-series indexes are **not** migrated by `ConfigureIndexesAsync(beginReindexingOutdated: true)`: its queued work item targets the unversioned base name (`audit-v1`), which doesn't match dated partitions (`audit-v1-2024.01`). `DailyIndex`/`MonthlyIndex` don't override `CreateReindexWorkItem`/`VersionedName`, so the queue path is a safe no-op for them. All time-series reindex tests call `index.ReindexAsync()` directly.

Per partition (`ReindexAsync`, under a distributed lock keyed on the alias):

1. Create `audit-v2-2024.01` with the new mapping.
2. Reindex v1 → v2 (first pass).
3. Swap aliases: remove `audit-v1-2024.01`, add `audit-v2-2024.01` (reads now hit v2).
4. Second-pass catch-up for docs written during the first pass.
5. Delete `audit-v1-2024.01` — only if `DiscardIndexesOnReindex` (default true) and the count comparison passed. A pass that didn't complete throws before this.

Partitions past `MaxIndexAge` are skipped (left for maintenance). The umbrella alias spans both migrated (v2) and not-yet-migrated (v1) partitions during the upgrade, so reads/writes keep working. Ordering: `GetIndexesAsync` → `.OrderBy(i => i.DateUtc)`; per-partition delete: `ElasticReindexer.ReindexAsync`.

**Concurrency:** *Within an index* a reindex is strictly sequential — one partition at a time (`await`ed `foreach` in `DailyIndex.ReindexAsync`), and each ES `_reindex` is a single **unsliced** task (library never sets `slices`). *Across indexes* it depends on the trigger: `configuration.ReindexAsync()` runs them sequentially (`foreach`), but `ElasticMigrationJob` runs them **in parallel** (`Task.WhenAll`, one task per outdated index). A shared distributed lock keyed on the alias (`reindex:<alias>`, held 20 min and renewed on progress) is intended to serialize a logical migration. This requires continuously valid ownership; it does not prove single server-task dispatch, prevent transport retries, or fence a stale controller after lease loss. So a single-index upgrade needs ~one partition of disk headroom; parallel multi-index runs need ~one in-flight partition per concurrent index.

**What triggers it:** Nothing runs a reindex automatically — no background timer, hosted service, or auto-discovered job. Three ways to trigger one: (1) **call `configuration.ReindexAsync()` / `index.ReindexAsync()` directly** — deterministic, what every reindex test uses, the recommended path. (2) **`ConfigureIndexesAsync(beginReindexingOutdated: true)`** (the default) only *enqueues* a `ReindexWorkItem`; it doesn't run it. Running it requires an `IQueue<WorkItemData>` on `ElasticConfiguration` AND a worker with `ReindexWorkItemHandler` registered to dequeue and process it — neither is wired up by the library. **If no queue is configured, `ConfigureIndexesAsync()` throws `InvalidOperationException` the moment an index is outdated** — this repo's own sample app (`samples/Foundatio.SampleApp/.../ElasticExtensions.cs`) avoids this by passing `beginReindexingOutdated: false`. Even fully wired up, this path is a no-op for time-series (see above). (3) **`ElasticMigrationJobBase`** is an abstract, opt-in helper to derive from and register in your own job runner (it correctly calls `ConfigureIndexesAsync(null, false)` then reindexes outdated indexes in parallel) — it is **not auto-registered, auto-discovered, or referenced anywhere** in this repo or its sample app; treat it as scaffolding, not a default mechanism. `MaintainIndexesJob` never reindexes (aliases/retention only).

**Recovering from a rolling restart mid-upgrade:** the lock (`reindex:audit`, 20 min TTL, renewed on progress) expires on its own if the holder dies — no explicit release needed, a new instance's `AcquireAsync` just waits then proceeds. The ES-side `_reindex` task runs server-side (`wait_for_completion=false`) and is unaffected by the client dying. A retried first pass **recopies the partition from the beginning**; it deliberately does not skip ahead based on the newest document already in the destination, because reindex copies in unordered doc order and such a watermark permanently skips older documents an interrupted pass never got to. Recopying converges because reindex writes by document id. Partitions are discovered by physical index name, not alias membership, so a partition whose alias was swapped but not yet deleted before a crash is still found and finished (recopy → swap → delete) on the next run. Two instances racing for the same index never double-migrate it: the lock serializes them, and the loser's post-lock version check finds the version already advanced and returns.

**Alias cutover is not a copy transaction:** writes use the unversioned dated alias (`audit-2024.01`). The alias definitions are moved together, but default-mode catch-up still follows promotion and can race with newer writes/deletes. Quiesced mode reconciles before promotion while the physical source is blocked. Do not claim losslessness merely from an atomic alias update.

**Why oldest → newest:** older partitions commonly receive less traffic, but backfills, corrections, deletes, and retention can still change them. Each quiesced partition uses a full final rescan regardless of age. Migration progresses partition by partition; an interrupted post-promotion attempt requires explicit recovery, not only the configured-version dispatcher. There is no global atomic migration of all partitions.

### Reindex Scripts

#### Rename a Field

```csharp
public EmployeeIndex(IElasticConfiguration configuration)
    : base(configuration, "employees", version: 2)
{
    RenameFieldScript(2, "dept", "department");

    // Keep both fields (don't remove original):
    RenameFieldScript(2, "oldName", "newName", removeOriginal: false);
}
```

Supports dotted paths for nested fields:

```csharp
RenameFieldScript(2, "data.oldField", "data.newField");
RenameFieldScript(2, "metadata.author.name", "metadata.author.displayName");
```

#### Remove a Field

```csharp
RemoveFieldScript(3, "deprecatedField");
RemoveFieldScript(3, "data.legacyField");  // nested path
```

#### Custom Transformation

```csharp
AddReindexScript(4, """
    if (ctx._source.containsKey('firstName') && ctx._source.containsKey('lastName')) {
        ctx._source.fullName = ctx._source.firstName + ' ' + ctx._source.lastName;
    }
    if (ctx._source.containsKey('status')) {
        ctx._source.isActive = ctx._source.status == 'active';
        ctx._source.remove('status');
    }
    """);
```

### Multi-Version Migration

Scripts are applied incrementally. Upgrading from v1 to v3 applies both v2 and v3 scripts:

```csharp
public EmployeeIndex(IElasticConfiguration configuration)
    : base(configuration, "employees", version: 3)
{
    RenameFieldScript(2, "dept", "department");           // v2
    AddReindexScript(3, "ctx._source.version = 3;");     // v3
}
```

When multiple scripts apply, they're wrapped in named functions and called sequentially.

### Moving Fields Between Objects

```csharp
RenameFieldScript(2, "data.oldField", "meta.newField");  // between parents
RenameFieldScript(3, "data.name", "displayName");         // promote to top-level
RenameFieldScript(4, "companyName", "data.company");      // demote to nested
```

## Retention Policy

### Configuring Retention

```csharp
public LogEventIndex(IElasticConfiguration configuration)
    : base(configuration, "logs", version: 1)
{
    MaxIndexAge = TimeSpan.FromDays(90);
    DiscardExpiredIndexes = true;

    // Time-based aliases for recent data windows
    AddAlias("logs-last-7-days", TimeSpan.FromDays(7));
    AddAlias("logs-last-30-days", TimeSpan.FromDays(30));
}
```

### How Retention Works

1. Each index has an expiration date based on its date + `MaxIndexAge`
2. `MaintainIndexesAsync()` checks for expired indexes
3. If `DiscardExpiredIndexes = true`, expired indexes are deleted
4. Writes to dates older than `MaxIndexAge` throw `ArgumentException`

### Running Maintenance

```csharp
// Use the built-in job
services.AddJob<MaintainIndexesJob>(o => o.ApplyDefaults<MaintainIndexesJob>());

// Or call directly
await _configuration.MaintainIndexesAsync();
```

## Querying Time-Series Indexes

### .Index() vs .DateRange()

- **`.Index(start, end)`** selects which physical partitions to query (index-level routing)
- **`.DateRange(start, end, field)`** filters documents within targeted indexes

These must be set independently. `DateRange` alone does NOT narrow index selection.

```csharp
var results = await repository.FindAsync(q => q
    .Index(start, end)                         // target partitions
    .DateRange(start, end, e => e.CreatedUtc)  // filter documents
);
```

### Large Range Fallback

| Index type | Threshold | Behavior |
|---|---|---|
| `DailyIndex` | Range >= 3 months, or exceeds `MaxIndexAge` | Falls back to alias (all partitions) |
| `MonthlyIndex` | Range > 1 year, or exceeds `MaxIndexAge` | Falls back to alias (all partitions) |

In the fallback case, the query targets the alias. `.DateRange()` still filters documents correctly.

### Time-Based Alias Queries

```csharp
// Query using a time-based alias instead of computing a range
var results = await repository.FindAsync(q => q.Index("logs-last-7-days"));
```

## Mapping Lifecycle

### How Mappings Are Applied by Index Type

| Index type | `ConfigureIndexesAsync` behavior | First write (no explicit configure) | New field mapping on existing data |
|---|---|---|---|
| `Index<T>` | Creates index or PUT Mapping | `EnsureIndexAsync` triggers create-or-update (one-time) | Automatic |
| `VersionedIndex<T>` | Same as `Index<T>` | Same | Automatic |
| `DailyIndex<T>` | **No-op** -- existing partitions never updated | Creates partition with full mapping only if missing | **Manual** |
| `MonthlyIndex<T>` | Same as `DailyIndex<T>` | Same | **Manual** |

### Updating Existing Daily/Monthly Partitions

| Strategy | Cost | When to use |
|----------|------|-------------|
| **Roll forward** (do nothing) | Zero | Feature can wait until enough data accumulates via retention |
| **PutMapping + update-by-query on all partitions** | High I/O | Need field searchable across all historical data immediately |
| **Targeted backfill** (recent partitions only) | Moderate | Need field on recent data; older data will age out |
| **Bump version** (full reindex) | High + disk doubling | Need type change on existing field |

**Practical recommendation**: Roll forward by default. For a `DailyIndex` with `MaxIndexAge` of 30 days, waiting 30 days gives full coverage for free.

### Mapping Resolver Cache

| Cache layer | Lifetime | How to invalidate |
|---|---|---|
| `ElasticMappingResolver` field cache | Auto-refreshes ~60 seconds | `index.MappingResolver.RefreshMapping()` |
| `_isEnsured` flag (Index/VersionedIndex) | Process lifetime | App restart or index deletion |
| `_ensuredDates` (DailyIndex) | Process lifetime per-date | `DeleteAsync(name)` or `Dispose()` |
| `ConfigureIndexesAsync` cache marker | 5 minutes (distributed) | Expires automatically; or `ConfigureIndexesAsync(force: true)` |

## Index Operations

### ConfigureIndexesAsync

Creates indexes and updates mappings. Protected by distributed lock + cache marker:

```csharp
await configuration.ConfigureIndexesAsync();

// Bypass cache marker (after structural changes)
await configuration.ConfigureIndexesAsync(force: true);

// Configure specific indexes (bypasses lock and cache)
await configuration.ConfigureIndexesAsync([myIndex]);
```

### MaintainIndexesAsync

Updates aliases for time-series indexes, deletes expired indexes:

```csharp
await configuration.MaintainIndexesAsync();
```

### ReindexAsync

```csharp
await configuration.ReindexAsync(async (progress, message) =>
{
    _logger.LogInformation("Reindex {Progress}%: {Message}", progress, message);
});

// Cancellation is not rollback: inspect alias/task state after a dispatched cutover request.
await configuration.ReindexAsync(cancellationToken: stoppingToken);
```

The original `ReindexAsync` overloads remain callable, with additive cancellation-aware overloads. Before cutover the caller token is observed and cleanup uses independent bounded tokens. After default-mode promotion starts, required catch-up does not inherit caller cancellation; a lost/cancelled alias response can already have applied. The queued path forwards the work-item cancellation token. `ReindexTaskLease` attempts to stop the recorded server task during unwinding, but a recorded task ID is not complete authority over unknown duplicate submissions or task lineage. Neither an exception nor task 404 proves rollback or permission to replay. See the [outcome table](../../../../docs/guide/reindex-safety.md#cancellation-and-outcome-handling) and [current release gates](../../../../docs/guide/reindex-safety.md#current-release-gates).

Two related behaviors in the same path. **Alias metadata survives the cutover**: `GetIndexAliasesAsync` returns each `AliasDefinition` and `CreateAddAction` copies `Filter`/`IndexRouting`/`SearchRouting`/`Routing`/`IsHidden`/`IsWriteIndex` onto the destination, because recreating a filtered alias without its filter would expose documents the alias existed to hide; a failed alias lookup throws `RepositoryException` rather than being treated as "no aliases". **Lock contention is not an error**: the real providers report a denied acquisition as `LockAcquisitionTimeoutException` (`CacheLockProvider.AcquireAsync` converts the underlying `null` into it), and the declared-non-nullable `AcquireAsync` may also return `null`, so the shared `TryAcquireReindexLeaseAsync` handles both and logs-and-returns instead of throwing or dereferencing null. **But denial does not distinguish cancellation from contention**: the acquire timeout is a token linked to the caller's, and `CacheLockProvider` swallows the `OperationCanceledException` raised while waiting and returns `null` — so a caller cancelled mid-acquisition arrives as `LockAcquisitionTimeoutException` too. Both denial paths therefore call `cancellationToken.ThrowIfCancellationRequested()` first, so shutting down surfaces as cancellation rather than as a silent "another migration is in progress" skip (`ReindexTests.ReindexAsync_WhenCancelledWhileWaitingForLock_ThrowsInsteadOfSkipping`).

Reindexing is throttled via `ReindexBatchSize` (documents per internal ES bulk batch, default 1000) and `ReindexRequestsPerSecond` (default unlimited), set on the index before calling `ReindexAsync`. Both are `null` by default (ES defaults apply) and flow through `Index<T>` → `ReindexWorkItem` → the `_reindex` API's `Source.Size`/`RequestsPerSecond`. Lower `ReindexBatchSize` if large documents trigger `es_rejected_execution_exception` ("rejected execution of coordinating operation") from Elasticsearch's [indexing pressure](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/indexing-pressure-settings) limit (10% of heap by default). Both throw `ArgumentOutOfRangeException` from `ReindexAsync` (which also throws `ArgumentNullException` for a `null` work item) if set to zero, negative, or (for `ReindexRequestsPerSecond`) `NaN`/infinite - checked explicitly with `float.IsNaN`/`float.IsInfinity` rather than relying on `<= 0`, since `+Infinity` isn't `<= 0`.

Task-status polling during reindex (`ElasticReindexer.InternalReindexAsync`) also backs off exponentially on failure — 1 second, doubling up to a 30 second cap, with +/-25% jitter (`ElasticReindexer.GetStatusRetryDelay`) — instead of retrying immediately, up to `MAX_STATUS_FAILS` (10) consecutive failures before giving up. The jitter prevents multiple reindex operations that fail from the same cluster-wide condition (e.g. indexing pressure) from retrying in lockstep.

A reindex reporting no progress for too long is treated as stalled and abandoned (`ElasticReindexer.GetNoProgressTimeout`). This defaults to 10 minutes, but scales up when `ReindexRequestsPerSecond` is set low enough that Elasticsearch's own inter-batch pause (`ReindexBatchSize ?? 1000` ÷ `ReindexRequestsPerSecond`, ×3 safety margin) would otherwise exceed 10 minutes - so a healthy, intentionally throttled reindex isn't mistaken for a stalled one and cancelled. The scaled timeout is computed in `double` (seconds) space and clamped to `TimeSpan.MaxValue` before constructing the result - an extreme `ReindexBatchSize`/`ReindexRequestsPerSecond` combination (e.g. a huge batch size with a near-zero rate) would otherwise overflow `TimeSpan`'s ~29,247 year range and throw `OverflowException` mid-reindex, abandoning an already-started, untracked server-side task.

### Explicit Index Compatibility Upgrades (ES Major-Version Upgrades)

**Task evidence is fail-closed:** copy counters are parsed independently of application serializer naming policy and must be nonnegative integers. A completed but timed-out copy is rejected. Task HTTP 404 does not prove termination; only a successful task read with `completed: true` authorizes current-attempt cleanup. Missing results retain artifacts for inspection. Native names are checked before removing generated prefixes, including when authenticating error-index provenance.

Independent of schema versioning (`VersionedIndex.Version`), built-in indexes implement `IIndexCompatibility` to report physical indexes created under an **older Elasticsearch major version** than the connected server. Compatibility remediation is intentionally explicit: neither `ConfigureIndexesAsync` nor `ElasticMigrationJobBase` checks or reindexes these indexes.

Custom physical-name subclasses override both `GetCompatibilityIndexPattern()` and `IsNativeIndexName(ReadOnlySpan<char>)` (`protected override` from external assemblies). Match complete native names; canonical-alias, error-marker, registration-conflict, and schema-precedence checks remain enforced. Wildcard deletion excludes closed indexes and includes hidden canonical aliases; explicitly named closed indexes can still be deleted.

- **Zero default compatibility requests**: `ConfigureIndexesAsync`, normal mapping/maintenance, and concrete deletion issue no compatibility metadata requests. Normal schema/mapping discovery includes open and hidden indexes, excludes closed partitions, and preserves virtual native date/version parsing. The explicit preflight uses one fresh `InfoAsync` plus one aliases/settings request per logical index, independent of partition count, including closed indexes for validation. Upgraded partitions are discovered through canonical aliases in the native pattern; no normal request adds `reindexed-v*`.
- **Strict names and aliases**: parse only native index structure. Remove one valid `reindexed-v{major}-` prefix only when the exact canonical alias is attached. Natural `-v`, `-error`, and `reindexed-v` names remain ordinary; Foundatio error indexes also require the exact hidden `.foundatio-reindex-error` marker. Ordinary concrete deletion keeps its one-request, zero-metadata `DELETE` path. An alias rejection or missing-index response invokes the compatibility resolver, which permits one backing index, rejects multiple targets, and requires a generated target to carry its exact canonical alias.
- **Registered destination reservations**: every other registration reserves its logical name, native physical names (including custom `IsNativeIndexName` hooks and error-index suffixes), and configured or dated daily/monthly aliases. An uncreated index still reserves its names, including when it has no upgrade candidates or is outside the requested batch. For example, upgrading `events` on ES9 must reject a registered `reindexed-v9-events` sibling before any write block or destination creation. Any native claim is sufficient to reject, even if multiple custom registrations overlap. These checks run again for candidates refreshed under the reindex lock. Fix the naming conflict through a planned migration; do not suppress it by temporarily dropping a registration.
- **Sequential major and schema state**: `IndexCompatibilityInfo.State` is derived as `Current`, `RequiresReindex`, or `Unsupported`. Upgrade ES7-created indexes on ES8 before ES9 even if `VersionedIndex.Version` never changes. If the logical alias still points to an older schema version, run the schema reindex first.
- **Offline and rollback contract**: stop writers, queue consumers, maintenance jobs, and alias managers. Reject pre-blocked sources. Take and verify a snapshot, close the old-server rollback window, then run compatibility reindexing. Restart or drain clients before writes resume because cached concurrency tokens refer to the deleted physical index.
- **Evidence sequence**: mark source, use the dedicated add-block API, refresh, `_create_from`, mark target, reindex with exact `X-Opaque-Id`, immediately apply the dedicated target block, verify failures/counts/mappings/explicit settings/aliases/shards, re-read source aliases and explicit settings, atomically delete source and attach original plus canonical aliases, unblock target, remove the workflow marker last. `_create_from` requires Elasticsearch 8.18+; consult the [API documentation for the deployed server version](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-create-from).
- **Recovery actions**: inspection returns `None`, `Wait`, `Finish`, or `ManualIntervention`. Public recovery only finishes a marked committed target with the canonical alias. Both marked pre-cutover artifacts remain manual after restart or an ambiguous request: an empty task listing cannot prove a delayed submission will never arrive. Only the running attempt may clean up after acknowledged setup with no copy dispatched, or positively confirmed termination of its exact task, before any cutover dispatch. It must also verify intact marked topology and no active or unidentified tasks. Error lineage needs `.foundatio-reindex-error` on every surviving artifact. An active task with a missing source or destination is contradictory evidence and reports manual intervention. The client sends each marker change, write block, and settings restoration once. Disable proxy retries for these mutations. Uncertain creation, fence changes, submission, cancellation, or cutover preserves the observed artifacts for inspection.
- **Callbacks and cancellation**: compatibility progress callbacks are awaited per physical index. Ordinary callback exceptions are logged and do not interrupt the upgrade. `OperationCanceledException` and lock-renewal failures still propagate through evidence-based handling. Batches are not transactional, and cancellation may be reported after a committed cutover. Inspect the original source before retrying.
- **Lossless preflight**: reject nonempty mapping-level `_source.includes`/`excludes` and generated destination names over 255 UTF-8 bytes before any batch mutation. Empty filter arrays are supported; never truncate generated names.
- **Names and Kibana**: supported non-dot physical names become `reindexed-v{major}-{canonical}` while repository aliases remain stable; a later major replaces the prior generated prefix. Kibana uses the same namespace and `_create_from`, but has a richer Saved Object state machine. Kibana's `.reindexed-v{major}-...` system-index variant remains unsupported because Foundatio rejects dot/system sources before mutation. Never run both workflows on one index concurrently; Foundatio cannot resume Kibana and never deletes its unmarked destination.
- **Unsupported sources and validation**: reject Elasticsearch before 8.18, closed/system/data-stream/ILM/CCR/non-standard indexes, `_source` disabled, pre-existing blocks, destination-template drift, duplicate source or target lineage, reserved destination names, and unregistered index instances. Validate the whole batch before mutation and repeat source/destination/schema checks under `reindex:{name}`.

The writer renews its lease independently of progress and waits for all configured target replicas before removing the source. After a restart, the target UUID and all alias definitions must match the attempt receipt from the atomic cutover. An unbound marker, a changed physical generation, or an uncertain submission requires manual inspection. Single-dispatch requests honor the client's forced node and node predicate, and fail before submission when no node is eligible.

### Reindex failure is never silent

`ReindexAsync` throws `ReindexIncompleteException` (a `RepositoryException`, carrying `OldIndex`/`NewIndex`/`Reason`) whenever the destination cannot be trusted as a complete replica: documents failed to copy, the copy task reported an error, the task finished but did not account for every document it matched (`created + updated + deleted + noops + version_conflicts != total`), the task reported completion but published no counters at all (so completeness could not be judged), Elasticsearch never returned a task, waiting was abandoned (stall or unreadable status), or the aliases could not be switched.

**Task-response fields are mapped explicitly with `[JsonPropertyName]`.** Elasticsearch names them in snake_case (`version_conflicts`, `caused_by`, `script_stack`) while the configured serializer only matches case-insensitively, which does not bridge an underscore. This is not cosmetic: an unbound counter is silent, and `version_conflicts` reading as `0` made the accounting check above conclude a *healthy* reindex had left documents unaccounted for. Guarded by `ElasticReindexerTests.TaskReindexResult_FromElasticsearchSnakeCaseBody_BindsEveryCounter`. Internally each copy pass returns a `ReindexOutcome` (`Completed`/`NotStarted`/`Abandoned`/`Failed`) plus a reason string rather than a single `Succeeded` bool — that bool conflated "never started", "gave up waiting" and "copied some documents but not all" into one indistinguishable `false` that the caller turned into a silent `return`. A failed copy retains recovery material, but retention does not authorize replay after promotion or uncertainty. A permitted retry recopies from the beginning; an unconfirmed live destination requires inspection instead.

`ElasticConfiguration.ReindexAsync` attempts every outdated index, collects failures, and throws an `AggregateException` at the end — one failing index doesn't block the others, but a partially failed migration is never reported as success. It clears its configure-indexes cache marker either way: the marker is what makes `ConfigureIndexesAsync` *skip*, so leaving it behind after a failure would suppress the very call that re-enqueues the reindex. `DailyIndex.ReindexAsync` by contrast aborts on the first failing partition, so newer partitions stay on the old version until the failure is fixed — the umbrella alias keeps serving both versions meanwhile.

**Document counts are compared on every reindex** (`VerifyDocumentCountsAsync`), not only when `DiscardIndexesOnReindex` is set — the check used to live inside the delete branch, so a `DeleteOld = false` reindex was never checked at all. It **never throws**: it warns and returns `false`, which keeps the old index. It deliberately isn't authoritative, because the aliases are already switched by the time it runs — documents hard-deleted through the alias shrink the destination while the frozen source still counts them (throwing there would force a retry that resurrects the deleted documents), scripts can drop documents via `ctx.op`, and post-cutover writes can offset genuinely-failed copies and mask a real shortfall. Per-pass accounting proves task completion, not concurrent consistency. Quiesced mode uses a separate exact pre-promotion gate.

**Required source/destination refreshes fail closed.** Missing or failed shard evidence cannot establish that a copy/count sees acknowledged writes. Only an absent, not-yet-created destination is allowed before its initial copy.

The same refresh runs **before catch-up planning samples the source**, for a sharper reason: planning reads one document to decide whether ids are ObjectIds, and zero hits is interpreted as "the source is empty", which previously disabled both catch-up and the change guard; the current empty-source plan retains per-primary checkpoint checks. A source bulk-loaded with `refresh_interval: -1` would look empty to planning while the copy — which refreshes first — copied a full index, promoting it with no catch-up and no refusal gate. Guarded by `ReindexTests.ReindexAsync_WhenSourceHasUnrefreshedWrites_DoesNotTreatItAsEmpty`.

**The `-error` failure index is searchable.** It used to be created with `dynamic: false`, which left the one artifact recording *which* documents were lost unqueryable. It now has an explicit `dynamic: strict` mapping matching the `ReindexFailure`/`ReindexFailureCause` records: `id`, `source_index` (where to replay from — note `index` is the *destination* Elasticsearch reported the failed write against), `status`, `cause.type`, `cause.reason`, `created_utc`. The copied document body (`source`) is `enabled: false` — stored and returned in `_source` for replay, but not indexed, since its shape is arbitrary and indexing it risks mapping conflicts in the index you rely on for recovery. Records are keyed by source document id, so a retried reindex overwrites rather than accumulating duplicates. Compute the name with the public `ElasticReindexer.GetFailureIndexName(index)`.

**Task status must be readable or the pass fails.** The per-document `failures` array and the created/updated/deleted/noop counters completeness is judged on live only in the *raw* task-status JSON — the client's typed `GetTasksResponse` doesn't model them, so they're read via `DeserializeRaw`, which needs `ApiCallDetails.ResponseBodyInBytes`. The transport discards that body unless direct streaming is disabled, which is **off by default**, so on any normally-configured client failure detection silently degraded to "no failures found": a reindex that copied *nothing* reported success and flipped the alias onto the empty destination. Every test configuration happened to call `DisableDirectStreaming()` for readable request logs, which masked it. `CreateStatusRequest` now opts just this one request into keeping the body (via `RequestConfiguration { DisableDirectStreaming = true }`, so the buffering cost stays off every other call), and `TryReadReindexStatus` fails closed — a missing or unparseable body yields `ReindexOutcome.Abandoned`, never a clean pass. `ReindexTests.ReindexAsync_WithDirectStreamingEnabled_StillDetectsFailedDocuments` is the guard and deliberately runs on a configuration that does *not* disable direct streaming.

### The queued path behaves like the direct one

Both `ReindexWorkItemHandler` constructors inspect the exact physical destination and durable completion, including dated partitions. The configuration constructor additionally uses its time provider/logging/lock provider. No configured-schema-version or aggregate-partition-version shortcut authorizes replay.

The handler returns no lock on ordinary contention within its bounded acquisition policy; caller cancellation propagates instead. Completion is checked before alias state, so a completed physical migration can be recognized after the alias advances. Missing/unreadable evidence never establishes success. See the completion and recovery sections below.

## Concurrency Safety

### Reindex Locking

- Lock key: `reindex:{alias}` (e.g., `reindex:employees`)
- Lock TTL: 20 minutes, auto-renewed during progress callbacks
- One logical migration at a time is the coordination requirement, not a guarantee after lease loss or duplicate transport dispatch
- Sequential version transitions (v1→v2, then v2→v3) must not overlap; enforce exclusive ownership and the current release gates
- `DailyIndex.MaintainAsync` takes the **same** lock around its alias update (1-minute TTL, 5-second acquire timeout) and skips that update if a reindex holds it. Which partition each alias should point at is decided from a snapshot of the index list, so a reindex flipping a partition's alias after that snapshot was read would have its cutover reverted by stale decisions — and because a partition whose `Version != CurrentVersion` has its aliases *removed*, the partition can end up with no alias and silently drop out of queries. The snapshot is read **under** the lock; reading it outside would reintroduce exactly the staleness the lock prevents. Skipping is safe because maintenance is periodic and idempotent. `DeleteOldIndexesAsync` deliberately runs **outside** the lock and is **not** skipped when a reindex holds it: it is unbounded (so holding the un-renewed lock across it would be unsafe), an entry-time expiry check does not prevent a long-running partition from expiring during migration. Coordinate destructive retention; the alias lock does not serialize that cleanup. `VersionedIndex.MaintainAsync` takes the same lock and **re-checks whether the alias exists under it**, because a cutover removes the alias from the old version before adding it to the new one; without the re-check maintenance would repair that gap by pointing the alias back at the version being migrated away from, leaving it spanning both versions. Guarded by `ReindexTests.MaintainAsync_WhileReindexHoldsTheLock_SkipsInsteadOfRevertingTheCutover` and `ReindexTests.VersionedIndexMaintainAsync_WhileReindexHoldsTheLock_DoesNotReAddTheAliasToTheOldVersion` (both verified RED without the lock).

The acquire timeout is deliberately short. A reindex holds the lock for minutes to hours, so a longer wait would never turn a skip into an acquisition — it would only stall callers like `ConfigureIndexesAsync`, which calls `MaintainAsync` on every index at startup. The wait exists only to ride out a competing maintenance run, which issues a handful of alias calls.

**The lock is only as distributed as the cache behind it.** `ElasticConfiguration` falls back to a `CacheLockProvider` over an `InMemoryCacheClient` when given neither a `cacheClient` nor a `lockProvider`, which serializes only within the current process — two instances would each believe they hold `reindex:{alias}` and could both copy and flip the same alias. The constructor now logs a warning in exactly that case (`IndexTests.Constructor_WithNoCacheOrLockProvider_WarnsThatLocksAreProcessLocal`), and `IElasticConfiguration.LockProvider`'s XML docs state the guarantee. Supplying a cache client alone is enough, since the lock provider is built over it.

### Crash Recovery

A client crash does not stop an asynchronous `_reindex` task or remove an index write block. The `foundatio-reindex-safety` journal records task dispatch intent and known task IDs, plus source-UUID-bound write-block intent/confirmation. The implementation pins dispatch to one node and checks the recorded task before another dispatch. An unknown task ID or missing task response requires operator reconciliation. Proven same-generation migration blocks are recoverable; operator blocks and ambiguous ownership are not cleared automatically. Owner-token/OCC checks prevent stale journal mutations.

A safe retry copies from the source again, without a destination timestamp watermark. A default full copy accepts existing destination keys only when their IDs and routing still match the source. A scripted default full copy requires an empty destination. An already-promoted destination without matching completion is not replayable in either mode. Configuration version discovery is not completion verification. See `docs/guide/reindex-safety.md` for operating assumptions and recovery steps.

### Second-Pass Catch-Up

Default mode selects timestamp catch-up when available, otherwise ObjectId `id` ranges. For unsupported IDs, it compares generation-bound checkpoint vectors for every primary shard. Initially empty sources also receive the change guard. For ObjectId catch-up, it scrolls the bounded sequence range for each primary, requires every operation to be represented by an eligible document, and verifies the actual `_id` and indexed `id` against the watermark. The non-timestamp modes check the source checkpoint again after promotion and retain the source if it moved.

These non-blocking checks do not prevent concurrent writes. Timestamp catch-up cannot see hard deletes. Destination writes can still race with post-promotion catch-up. Use quiesced mode for verified mutable-data cutover.

### Quiesced cutover (`QuiesceSource`)

The first full pass is live. After it completes, `IndexWriteBlock` uses the dedicated add-block API and verifies shard acknowledgement before reconciling. Final copying, reconciliation, and verification precede atomic alias promotion. The old physical source stays fenced through cleanup or retention. Time-series interrupts writes through one dated alias at a time.

The final copy scans the entire source independent of timestamps/ID formats. It verifies a generation-bound vector for every primary before/after reconciliation. Copy counters cannot establish source stability: byte-identical writes can still increment `updated`.

Unscripted deletion reconciliation scans all destination `(id,routing)` keys, even at equal counts, uses routed `_mget`, and validates every lookup and bulk-delete result. A read error is never an absence. Scripted mode clears the unpromoted destination before its full final copy so newly no-op/deleted output cannot survive from pass one. Expected final cardinality is `total - noops - deleted`; undercounts and overcounts fail before promotion. `StartUtc` is rejected for quiesced promotion.

Task and pre-dispatch block cleanup use independent timeouts. Before a single alias dispatch, the reindexer records intent by logical alias. An unconfirmed response keeps the record and any quiesced source fence for inspection, including when the old alias is still visible. The write outage scales with full-source and destination work. See the public reindex-safety guide and `ReindexSafetyTests`/`ReindexRecoveryTests`.

### Completion records

`foundatio-reindex-completions` stores one record per logical physical migration after required work succeeds and before source deletion. Its versioned, bounded SHA-256 ID encodes the alias/source/destination tuple unambiguously. Validation checks identity fields, destination UUID, and a fingerprint of script, timestamp field, start range, and quiesce mode. Throughput and cleanup settings are intentionally excluded.

A matching record is acknowledged without replay. An unpromoted destination may be copied only when the source still owns its alias (or that alias is absent) and task/block safety state permits it. A promoted destination with no matching record is **unconfirmed in either mode**. The removed `PromotedAfterVerification` branch incorrectly inferred a prior attempt's protocol from a new request flag; it must not be restored.

Unavailable completion or generation reads fail closed. Old record formats are not accepted as the new contract. Completion does not turn the default non-blocking mode into lossless online migration. Ordinary startup only discovers versions; explicit recovery uses exact work-item identities.

### ConfigureIndexesAsync Concurrency

Multiple distributed processes calling `ConfigureIndexesAsync` on startup:

1. Cache check → return immediately if marker exists
2. Distributed lock → serialize concurrent callers
3. Double-check cache after acquiring lock
4. Full configure pass on all indexes in parallel
5. Set 5-minute TTL cache marker

Cache marker key includes a hash of all index names/versions. New deployments automatically bypass stale markers.

## Index Configuration

### Index Settings

```csharp
public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
{
    base.ConfigureIndex(idx.Settings(s => s
        .NumberOfShards(3)
        .NumberOfReplicas(1)
        .RefreshInterval(new Duration(TimeSpan.FromSeconds(5)))
        .Analysis(a => a
            .AddSortNormalizer()
        )));
}
```

### In-Place Analysis Upgrades (analyzers/tokenizers/filters)

When a `VersionedIndex` already exists and `ConfigureAsync` runs again, dynamic settings (including the
`Analysis` block: analyzers, tokenizers, token filters, normalizers, char filters) are applied in place via
`PutSettings(.Reopen())` rather than requiring a new index version. The reopen briefly closes and reopens the
index so newly added analysis components take effect; existing documents are not reindexed, so the new
component only applies to writes/queries after the upgrade.

Before applying, `UpdateIndexAsync` diffs the desired analysis components against the live index and logs a
`requires close/reopen` warning for each genuinely new component.

**Analysis settings location — `Settings.Index.Analysis` vs root `Settings.Analysis`:** these are two
different shapes of the same data:

- **Read path (`GetSettingsAsync`)** returns analysis nested under the `index` key, i.e.
  `response.Settings[name].Settings.Index.Analysis`. This is the canonical location for the *current* live
  state and is what the diff reads. The root `Settings.Analysis` is **not** populated on reads.
- **Write path (create/update request)** uses the root `Settings.Analysis` shape (what your
  `ConfigureIndex(...).Analysis(...)` builds). This is the *desired* state sent to Elasticsearch.

So the in-place diff compares desired root `Settings.Analysis` (from `ConfigureIndex`) against current
`Settings.Index.Analysis` (from `GetSettingsAsync`). Reading the current set from the root `Settings.Analysis`
returns nothing, which makes every existing component look new and falsely warns on every upgrade — always
read current analysis from `Settings.Index.Analysis`.

### Query Field Restrictions

```csharp
public class EmployeeIndex : VersionedIndex<Employee>
{
    // Restrict which fields can be queried via FilterExpression
    public override ISet<string> AllowedQueryFields { get; } = new HashSet<string> { "company_id", "name", "age" };
    public override ISet<string> AllowedAggregationFields { get; } = new HashSet<string> { "company_id", "age" };
    public override ISet<string> AllowedSortFields { get; } = new HashSet<string> { "created_utc", "name" };
}
```

## Failure Log Messages

| Level | Message | Meaning |
|-------|---------|---------|
| Error | `Error updating index ({name}) settings` | Index settings PUT failed |
| Error | `Error updating index ({name}) mappings.` | PUT Mapping failed |
| Error | `Error updating index ({name}) mappings. Changing existing fields requires a new index version.` | Tried to change existing field type on VersionedIndex |
| Warning | `Adding new analyzer/tokenizer/filter to existing index (requires close/reopen)` | New analysis component needs index close/reopen |
| Error | `Error getting task status while reindexing: {OldIndex} -> {NewIndex}` | Task status poll failed (e.g. `es_rejected_execution_exception` from indexing pressure); retried with exponential backoff (1s, doubling, capped at 30s) |
| Error | `Failed to get the status {N} times in a row for reindex task ... reindexing {OldIndex} -> {NewIndex}` | Status polling exceeded its failure budget. Cleanup attempts to stop the task and confirm termination; unconfirmed dispatch/termination leaves a durable replay fence for inspection |

DailyIndex never emits mapping errors from the built-in configuration path (since `ConfigureAsync` is a no-op).

## Operating contract reference

Use [Reindex Safety and Recovery](../../../../docs/guide/reindex-safety.md) for destination exclusivity, producer retry/idempotency, pipeline and routing constraints, cancellation outcomes, least-privilege checks, retention coordination, and acceptance. “Verified” is protocol accounting and membership/cardinality validation, not a byte-for-byte checksum.
