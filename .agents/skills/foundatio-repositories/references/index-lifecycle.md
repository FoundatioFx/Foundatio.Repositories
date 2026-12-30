# Foundatio.Repositories -- Index Lifecycle

> Applies to: All versions. Code examples use v8+ syntax. For v7 mapping syntax see [patterns-v7.md](patterns-v7.md).

Full documentation: https://github.com/FoundatioFx/Foundatio.Repositories/blob/main/docs/guide/index-management.md

## Index Types

| Type | Use Case | Naming | Key Properties |
| --- | --- | --- | --- |
| `Index<T>` | Simple entities, single index | `employees` | `BulkBatchSize`, `ReindexBatchSize`, `ReindexRequestsPerSecond` |
| `VersionedIndex<T>` | Evolving schemas, automatic reindex | `employees-v2` + `employees` alias | `Version`, `DiscardIndexesOnReindex`, `RequireEmptyIndexOnReindex` |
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

### How Versioned Indexes Work

1. Each version creates a separate index (`employees-v1`, `employees-v2`)
2. An alias (`employees`) always points to the current version
3. When you increment the version, data is migrated via reindex — but that reindex must be explicitly triggered; nothing runs it automatically (see "What triggers it" below)

### Version Upgrade Process

The upgrade itself is always these 5 steps, whether triggered directly or via the queue (see "What triggers it" below for which to use):

1. New index created (`employees-v2`) with new mapping
2. Elasticsearch reindex API copies data from v1 to v2
3. Reindex scripts transform data during migration
4. Writes to v1 blocked (**they fail with a 403 for a moment**), last changes copied, all aliases atomically switched to v2; if anything wasn't copied, `ReindexIncompleteException`, writes allowed again and all aliases stay on v1. Alias definitions (filter, routing, `is_write_index`, `is_hidden`) are copied unchanged, except that an alias the new index already has, for example from `ConfigureIndexAliases`, keeps the new definition. Elasticsearch accepts a filter on a field that no longer exists, so declare the alias on v2 if you rename or remove a field that its filter uses. If Elasticsearch rejects a copied filter because it doesn't fit the new mapping, the reindex throws the same exception
5. Old index deleted (if `DiscardIndexesOnReindex = true` and both hold the same number of documents; otherwise kept with a warning)

**Documents left by an interrupted reindex:** the next run reuses the new index, so documents deleted from v1 in the meantime stay in v2. Set `RequireEmptyIndexOnReindex = true` (default `false`) to throw a `ReindexIncompleteException` before anything is copied. Then delete the new index and run the reindex again.

**Prefer `configuration.ReindexAsync()` / `index.ReindexAsync()` to run this directly** — see "What triggers it" below; `ConfigureIndexesAsync()`'s default only enqueues a work item and throws if no queue is configured.

### Version Upgrades for Time-Series Indexes (Daily/Monthly)

`DailyIndex`/`MonthlyIndex` migrate **one dated partition at a time**, oldest → newest. Each partition's old index is deleted as the *final step of that partition's own reindex*, before the next partition starts — it never duplicates all partitions then bulk-deletes the originals. Peak extra disk = ~one partition, not the whole dataset.

> **Trigger explicitly with `configuration.ReindexAsync()` or `index.ReindexAsync()`.** Unlike a single `VersionedIndex<T>`, time-series indexes are **not** migrated by `ConfigureIndexesAsync(beginReindexingOutdated: true)`: a work item describes one index, not dated partitions (`audit-v1-2024.01`), so it only logs a warning for them. All time-series reindex tests call `index.ReindexAsync()` directly.

Per partition (`ReindexAsync`, under a distributed lock keyed on the alias):

1. Create `audit-v2-2024.01` with the new mapping.
2. Reindex v1 → v2 (first pass).
3. Catch up on docs written during the first pass.
4. Block writes to `audit-v1-2024.01` (they fail with a 403) and catch up on the last changes.
5. Swap aliases: remove `audit-v1-2024.01`, add `audit-v2-2024.01` with the same alias settings.
6. Delete `audit-v1-2024.01` — only if `DiscardIndexesOnReindex` (default true) and both hold the same number of documents. Otherwise it is kept with a warning, which later reindexes repeat, and still refuses writes; maintenance leaves it alone.

A partition that fails keeps its aliases and doesn't stop the others. `ReindexAsync` throws an `AggregateException` at the end.

Partitions past `MaxIndexAge` are skipped (left for maintenance). The umbrella alias spans both migrated (v2) and not-yet-migrated (v1) partitions during the upgrade, so reads/writes keep working. Ordering: `GetIndexesAsync` → `.OrderBy(i => i.DateUtc)`; per-partition delete: `ElasticReindexer.ReindexAsync`.

**Concurrency:** *Within an index* a reindex is strictly sequential — one partition at a time (`await`ed `foreach` in `DailyIndex.ReindexAsync`), and one ES `_reindex` task at a time (library never sets `slices`; a catch-up runs one task per 10,000 changed docs of a shard, one after the other). *Across indexes* it depends on the trigger: `configuration.ReindexAsync()` runs them sequentially (`foreach`), but `ElasticMigrationJob` runs them **in parallel** (`Task.WhenAll`, one task per outdated index). A distributed lock keyed on the alias (`reindex:<alias>`, held 20 min, auto-renewed on progress) still caps a given index to one reindex cluster-wide across pods. So a single-index upgrade needs ~one partition of disk headroom; parallel multi-index runs need ~one in-flight partition per concurrent index.

**What triggers it:** Nothing runs a reindex automatically — no background timer, hosted service, or auto-discovered job. Three ways to trigger one: (1) **call `configuration.ReindexAsync()` / `index.ReindexAsync()` directly** — deterministic, what every reindex test uses, the recommended path. (2) **`ConfigureIndexesAsync(beginReindexingOutdated: true)`** (the default) only *enqueues* a `ReindexWorkItem`; it doesn't run it. Running it requires an `IQueue<WorkItemData>` on `ElasticConfiguration` AND a worker with `ReindexWorkItemHandler` registered to dequeue and process it — neither is wired up by the library. **If no queue is configured, `ConfigureIndexesAsync()` throws `InvalidOperationException` the moment an index that isn't time-series is outdated** — this repo's own sample app (`samples/Foundatio.SampleApp/.../ElasticExtensions.cs`) avoids this by passing `beginReindexingOutdated: false`. Even fully wired up, this path skips time-series indexes (see above). (3) **`ElasticMigrationJobBase`** is an abstract, opt-in helper to derive from and register in your own job runner (it correctly calls `ConfigureIndexesAsync(null, false)` then reindexes outdated indexes in parallel) — it is **not auto-registered, auto-discovered, or referenced anywhere** in this repo or its sample app; treat it as scaffolding, not a default mechanism. `MaintainIndexesJob` never reindexes (aliases/retention only).

**Recovering from a rolling restart mid-upgrade:** the lock (`reindex:audit`, 20 min TTL, renewed on progress) expires on its own if the holder dies — no explicit release needed, a new instance's `AcquireAsync` just waits then proceeds. The ES-side `_reindex` task runs server-side (`wait_for_completion=false`) and keeps going when the client dies; the next run cancels it before it copies the whole partition again. A partition whose alias was already swapped is not copied again, because that could overwrite newer docs; its old index is kept for you to compare and delete. Two instances racing for the same index never double-migrate it: the lock serializes them, and the loser's post-lock version check finds the version already advanced and returns.

**Write flip / no gap:** writes target the unversioned dated alias (`audit-2024.01`). After the first pass and the first catch-up, v1 refuses writes (403), the last changes are copied, and all aliases on the old partition (dated + umbrella + windowed) are repointed to v2 in a **single atomic `UpdateAliasesAsync`** → no accepted write is lost, but the app has to repeat refused ones. See [Catch-Up](#catch-up).

**Why oldest → newest:** time-series writes land in the current period, so old partitions are effectively immutable — migrating them first means near-empty catch-up and no write contention, while the one volatile (current) partition is done last with the smallest window of refused writes. Also frees disk progressively from oldest data, and is deterministic/resumable (each run lists only still-old-version partitions via the min-version `GetCurrentVersionAsync`, so an interrupted run resumes with the remainder in the same order). Introduced as an index-management stability fix (2017).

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
await configuration.ReindexAsync(progressCallbackAsync: async (progress, message) =>
{
    _logger.LogInformation("Reindex {Progress}%: {Message}", progress, message);
});
```

Reindexing is throttled via `ReindexBatchSize` (documents per internal ES bulk batch, default 1000) and `ReindexRequestsPerSecond` (default unlimited), set on the index before calling `ReindexAsync`. Both are `null` by default (ES defaults apply) and flow through `Index<T>` → `ReindexWorkItem` → the `_reindex` API's `Source.Size`/`RequestsPerSecond`. Lower `ReindexBatchSize` if large documents trigger `es_rejected_execution_exception` ("rejected execution of coordinating operation") from Elasticsearch's [indexing pressure](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/indexing-pressure-settings) limit (10% of heap by default). Both throw `ArgumentOutOfRangeException` from `ReindexAsync` (which also throws `ArgumentNullException` for a `null` work item) if set to zero, negative, or (for `ReindexRequestsPerSecond`) `NaN`/infinite - checked explicitly with `float.IsNaN`/`float.IsInfinity` rather than relying on `<= 0`, since `+Infinity` isn't `<= 0`. The last changes are copied without `RequestsPerSecond`, because writes are blocked until then.

Task-status polling during reindex (`ElasticReindexer.InternalReindexAsync`) also backs off exponentially on failure — 1 second, doubling up to a 30 second cap, with +/-25% jitter (`ElasticReindexer.GetStatusRetryDelay`) — instead of retrying immediately, up to `MAX_STATUS_FAILS` (10) consecutive failures before giving up. The jitter prevents multiple reindex operations that fail from the same cluster-wide condition (e.g. indexing pressure) from retrying in lockstep.

A reindex reporting no progress for too long is treated as stalled and abandoned (`ElasticReindexer.GetNoProgressTimeout`). This defaults to 10 minutes, but scales up when `ReindexRequestsPerSecond` is set low enough that Elasticsearch's own inter-batch pause (`ReindexBatchSize ?? 1000` ÷ `ReindexRequestsPerSecond`, ×3 safety margin) would otherwise exceed 10 minutes - so a healthy, intentionally throttled reindex isn't mistaken for a stalled one and cancelled. The scaled timeout is computed in `double` (seconds) space and clamped to `TimeSpan.MaxValue` before constructing the result - an extreme `ReindexBatchSize`/`ReindexRequestsPerSecond` combination (e.g. a huge batch size with a near-zero rate) would otherwise overflow `TimeSpan`'s ~29,247 year range and throw `OverflowException` mid-reindex, abandoning an already-started, untracked server-side task.

## Concurrency Safety

### Reindex Locking

- Lock key: `reindex:{alias}` (e.g., `reindex:employees`)
- Lock TTL: 20 minutes, auto-renewed during progress callbacks
- Only one reindex per logical index can run at a time
- The lock is kept in the `ICacheClient` of the configuration, so it only covers one process unless a distributed cache is configured
- Sequential version transitions (v1→v2, then v2→v3) cannot overlap

### Crash Recovery

If an instance crashes mid-reindex, the lock is never explicitly released — it expires 20 minutes after the last renewal, and another instance's `AcquireAsync` then proceeds. The Elasticsearch-side `_reindex` task runs server-side (`wait_for_completion=false`) and keeps going when the client dies. The next run cancels it and copies everything again, because documents are not copied in order. If it crashed while writes were blocked, the next run allows them again before it copies. If the alias had already moved, nothing is copied and the old index is kept. See "Recovering from a rolling restart mid-upgrade" above for the time-series specifics.

### Failures

`ReindexIncompleteException` (from `IIndex.ReindexAsync`; wrapped in `AggregateException` by time-series indexes and `configuration.ReindexAsync()`) means that a complete copy wasn't confirmed. The aliases still point to the old index and the reindex can be run again (`ReindexAsync` creates a deleted new index with its mappings, a queued work item fails without it; delete it with the Elasticsearch API, because `DeleteAsync()` of the index class also deletes the old index), unless the message says that the aliases may have moved. Then the old index also keeps refusing writes. Check where the aliases point: if it is the new index, everything was copied before they moved. If it is the old one, writes fail until the reindex runs again. Rejected documents are recorded in `{newIndex}-error`.

It also throws if the new index holds fewer docs than the old one, apart from those a script skipped (not with `StartUtc`). Check if docs replace each other because they share an id or a script changes `ctx._id`. If the new index was deleted during the copy, delete it again before the next run, because Elasticsearch created it with guessed mappings.

A pass that fails only because of load is copied again from the beginning, up to 3 times (about 5, 10 and 20 seconds apart). That means a task error of type `es_rejected_execution_exception` or `circuit_breaking_exception`, or status 429/503 for every failed document. On ES 9.5 a search that fails on some shards is an error too; every entry in its `failed_shards` has to be one of those types. Only the last attempt's failures are recorded. This applies to the first pass and to the catch-up while the old index still accepts writes, which looks up the changes again each time. If another reindex moved the alias or the new index was deleted since, it throws instead. The last pass is never repeated, because the old index would refuse writes for longer: the reindex fails, the old index accepts writes again and the alias stays. The passes of a work item with a `StartUtc` whose alias had already moved aren't repeated either, because newer documents could be overwritten.

### Catch-Up

One pass copies what was added or updated during the first. Then `PUT /{old}/_block/write` makes the old index **refuse writes with a 403** (`cluster_block_exception`) and waits for those in progress, one more pass copies the rest, and the alias moves. Usually less than a second. Changes are found by the sequence numbers of each shard (`_seq_no`), so no timestamp or ObjectId ids are needed.

- If anything fails before the alias moved, the old index accepts writes again. If the process died, the next run allows them first. An app that went back to the old version doesn't reindex, so allow them by hand: `PUT {old}/_settings { "index.blocks.write": false }`. A block you set yourself is removed as well.
- Once the alias moved, an old index that is kept **still refuses writes**, because they would be missing from the new index. To go back to it, allow writes by hand as above, then move the aliases back. An app with the old version still works: it writes through the alias.
- `PatchAllAsync` with a `ScriptPatch` or `PartialPatch` doesn't throw when the block refuses documents, it only returns a lower count.
- `PatchAllAsync`, and `PatchAsync(ids)` with a `JsonPatch` or `ActionPatch`, write to the index they read from, not to the alias. One that reads before the switch and writes after it throws if the old index is kept. Run it again.
- Deletes aren't copied: the new index holds more docs and the old index is kept.
- To drop docs in a reindex script, set `ctx.op = 'delete'`, not `noop`: a doc that is copied twice would stay in the new index. The old index is always kept if a script skipped docs.
- With `index.disable_sequence_numbers: true` changes can't be found, so the reindex throws if the old index changes meanwhile.

`ReindexWorkItem.StartUtc` copies every doc changed since then even if the alias has already moved. It then replaces newer docs in the new index. With `StartUtc` the old index is never deleted. `OldIndex` and `NewIndex` must each name one concrete index, not an alias.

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
| Information | `Keeping old index {OldIndex}, which refuses writes from now on, after reindexing to {NewIndex}` | The new index is in use and `DiscardIndexesOnReindex` is `false` |
| Warning | `Keeping old index {OldIndex}, which refuses writes from now on, after reindexing to {NewIndex} because they may not hold the same documents.` | The new index is in use. The counts differ, a script skipped documents or `StartUtc` was set. Compare the two, then delete the old index yourself |
| Warning | `Old index {OldIndex} still exists because an earlier reindex to a newer version of {IndexName} was interrupted or could not confirm that both hold the same documents.` | Repeated by every later `ReindexAsync` until you delete the old index |
| Warning | `Canceling reindex task {ReindexTaskId} because it still writes to {NewIndex}` | An earlier reindex stopped before its Elasticsearch task did |
| Warning | `Elasticsearch throttled the reindex {OldIndex} -> {NewIndex}, copying again in {Delay}` | The pass failed only because of load. If it happens often, lower `ReindexBatchSize` or `ReindexRequestsPerSecond` |

DailyIndex never emits mapping errors from the built-in configuration path (since `ConfigureAsync` is a no-op).
