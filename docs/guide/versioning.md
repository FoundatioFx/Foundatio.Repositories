# Versioning

Foundatio.Repositories provides optimistic concurrency control (OCC) for documents that implement `IVersioned`. This guide explains what the version is, which operations check it, how retries work, and the known gaps.

::: info Audit in progress
The behavior described here is the **current** behavior. Several inconsistencies are tracked in [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344). They're called out below as **Known gap**.
:::

## Enabling Versioning

Implement `IVersioned` on your entity:

```csharp
using Foundatio.Repositories.Models;

public class Employee : IIdentity, IHaveDates, IVersioned
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public DateTime CreatedUtc { get; set; }
    public DateTime UpdatedUtc { get; set; }
    public string Version { get; set; } = string.Empty;  // Required by IVersioned
}
```

## What the Version Is

`Version` is an `ElasticDocumentVersion` serialized as `"primaryTerm:sequenceNumber"`, e.g. `"1:42"`. Both numbers come from Elasticsearch **hit metadata**, not from the document body:

| Field | Meaning |
| --- | --- |
| `_seq_no` | Increases with **every operation on the shard**, not per document. Two consecutive writes to the same document can go from `1:42` to `1:57` if other documents on that shard were written in between. |
| `_primary_term` | Increases each time a new primary takes over the shard (failover). |

Versions are ordered by primary term first, then by sequence number. They're only comparable for the **same document in the same index**. Different shards and different indexes have independent sequences.

Elasticsearch returns these values on GET/mget responses, on write responses, and on search hits **only** when the search asks for them with `seq_no_primary_term=true`. The repository does that automatically for `IVersioned` types.

::: tip `_version` is something else
Elasticsearch also has `_version`, a per-document write counter. Since Elasticsearch 7.0 it can't be used for optimistic concurrency, because it isn't safe across primary failover. The supported mechanism is `if_seq_no` + `if_primary_term` ([Elasticsearch docs](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/optimistic-concurrency-control)). That's what this library uses. External versioning (`version_type=external`) isn't used. It's meant for a system where another store owns the version, it can't be combined with `if_seq_no`, and the Update API doesn't support it.
:::

## Read-Modify-Write Cycle

```csharp
// 1. Read document (Version is populated from hit metadata)
var employee = await repository.GetByIdAsync(id);
Console.WriteLine(employee.Version);  // e.g., "1:42"

// 2. Modify document
employee.Name = "John Smith";

// 3. Save document. Elasticsearch receives if_seq_no=42 & if_primary_term=1.
await repository.SaveAsync(employee);
// Success: employee.Version is updated from the write response (e.g., "1:57")
// Mismatch: VersionConflictDocumentException (HTTP 409)
```

```mermaid
sequenceDiagram
    participant A as Process A
    participant B as Process B
    participant ES as Elasticsearch

    A->>ES: GetByIdAsync (version 1:42)
    B->>ES: GetByIdAsync (version 1:42)
    A->>ES: SaveAsync (if_seq_no=42)
    ES-->>A: Success (new version 1:57)
    B->>ES: SaveAsync (if_seq_no=42)
    ES-->>B: 409 -> VersionConflictDocumentException
```

## Where the Version Comes From on Reads

| Read | How `Version` is set |
| --- | --- |
| `GetByIdAsync` / `GetByIdsAsync` | Always overwritten from GET metadata. **Known gap:** when metadata is missing it becomes `"0:0"`. |
| `FindAsync` / `FindOneAsync` / `SearchAsync` | Overwritten from hit metadata **when present**. Otherwise the stored `_source` value is kept. |
| Cache hit | Returns the cached `FindHit`, whose `Version` was taken when it was cached. A cached document can be stale; saving it fails safely with a 409. |
| `FindAsAsync<TResult>` | On an `IVersioned` repository the search requests sequence numbers, so a `TResult` that implements `IVersioned` gets `Version` overwritten from hit metadata, like `FindAsync`. If `TResult` doesn't implement `IVersioned`, only `hit.Version` carries the current version. |
| `top_hits` aggregations | Built from `_source` only. Any `version` here is the stale stored value. |

`hit.Version` (on `FindHit<T>`) and `hit.Document.Version` normally agree for repository reads.

### The stored `_source.version` is stale

Today `IVersioned.Version` is also serialized into the document body. The value is written **before** Elasticsearch assigns the new sequence number, so the stored value is always the version the write started from, not the version it produced. Script and Partial patches (Update API) never touch it at all.

The repository ignores it on reads (see the table above), but raw Elasticsearch queries, Kibana and other clients see a misleading value. **Do not query, sort or aggregate on `version` in `_source`**, and don't treat it as the document's current version. Removing it from `_source` is tracked in [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344).

### Versions after reindex

Reindexing (schema migrations via `VersionedIndex`, `ReindexAsync`, moving documents between daily or monthly indexes) writes the documents into a new index with fresh sequence numbers. Elasticsearch does **not** preserve `_seq_no`/`_primary_term`. A version captured before the reindex is meaningless against the new index. It usually causes a 409 on the next save, but that isn't guaranteed: the new index can assign the same `primaryTerm:sequenceNumber` pair, and since the save only sends that pair (not the index it came from), a stale copy can pass the check and overwrite migrated data. Re-read documents after a reindex instead of reusing versions captured before it.

### Caching and versions

When caching is enabled, cached reads return the `FindHit` (and its `Version`) as it was when cached. If the document has changed since, saving the cached copy fails with `VersionConflictDocumentException`, which is the safe outcome. Re-read with `o.Cache(false)` and retry. The cache population race (stale data cached after invalidation) is tracked separately in [#323](https://github.com/FoundatioFx/Foundatio.Repositories/issues/323).

## Concurrency Model per Operation

| Operation | Mechanism | Uses your `Version`? | Retries |
| --- | --- | --- | --- |
| `AddAsync` | `op_type=create` | No (a duplicate id raises `DuplicateDocumentException`) | 429/503/write block: `Retry(n)` times (default 10) |
| `SaveAsync` | index with `if_seq_no`/`if_primary_term` from `Version` | **Yes**, unless `SkipVersionCheck()` | 429/503: `Retry(n)` times (default 10). 409 is never retried, and neither is a write block when the version is checked |
| `PatchAsync(id)` / `PatchAsync(ids)` ScriptPatch / PartialPatch | Update API with `retry_on_conflict` | No: last write wins | 409: server-side, `Retry(n)` times (default 10). 429/503/write block: `Retry(n)` times (default 10) |
| `PatchAsync(id)` / `PatchAsync(ids)` JsonPatch / ActionPatch, or Partial with a default pipeline | Read by ID, apply, index in the same place. `if_seq_no` **from that read** only for `IVersioned` entities without `SkipVersionCheck()` | No: checks against the fresh read (versioned only). **Non-versioned entities:** no check, so a change between the read and the write is silently overwritten | `Retry(n)` times (default 10), only the documents that conflicted, were rejected or couldn't be read |
| `PatchAsync(id)` / `PatchAsync(ids)` ScriptPatch with a default pipeline | update-by-query, one request per ID | No | `Retry(n)` times (default 10), with an index refresh before each retry of a conflict |
| `PatchAllAsync`, except the next row | Searches for the IDs one page at a time, then the same as `PatchAsync(ids)` | No | The same as `PatchAsync(ids)` |
| `PatchAllAsync` ScriptPatch with caching disabled and no runtime fields | update-by-query, `conflicts=proceed` | No | None. Throws after the other documents are patched |
| `RemoveAsync(document)` / `RemoveAsync(documents)` | delete with `if_seq_no`/`if_primary_term` from `Version` | **Yes**, unless `SkipVersionCheck()` or the document has no version | 429/503: `Retry(n)` times (default 10). 409 is never retried, and neither is a write block when the version is checked |
| `RemoveAsync(id)` / `RemoveAsync(ids)` | delete | No | 429/503/write block: `Retry(n)` times (default 10) |
| `RemoveAllAsync` (no listeners, no cache) | delete-by-query, `conflicts=proceed` | No | Up to `Retry(n)` more passes (default 10) while conflicts remain, only over the documents that matched at the start. Leftovers are only logged |
| `RemoveAllAsync` with runtime fields (no listeners, no cache) | Searches for the IDs one page at a time, then delete-by-query for each page | No | The same as the previous row |

Patches are **last-write-wins by default** for your copy of the document. There's no option today to patch only if the document is still at a version you read. Use a read-modify-`SaveAsync` cycle when you need that.

### Query-based writes check against a snapshot

Update-by-query (`PatchAllAsync` with a `ScriptPatch` and no cache) and delete-by-query (`RemoveAllAsync` with no cache and no listeners) take a snapshot of the matching documents, then write each one with a sequence-number check against **that snapshot**. A concurrent change is never overwritten: the document is counted as a version conflict and skipped. If the query uses runtime fields, both [search for the documents first](/guide/patch-operations#patch-by-query-patchallasync), because these requests can't contain them.

- `PatchAllAsync` then throws `VersionConflictDocumentException`. It doesn't try again, because Elasticsearch doesn't say which documents conflicted, and a script like `ctx._source.count++` would run twice on the others. If every document has to get the script, search for the IDs and call `PatchAsync(ids, script)` instead, which retries each conflict, or [patch the skipped documents afterwards](#patch-the-documents-that-update-by-query-skipped).
- `RemoveAllAsync` tries again, but only deletes documents that matched when it started and still match. A document that was added in the meantime is kept.

Both also skip a document that was saved but isn't searchable in its new version yet, unless you pass `ImmediateConsistency()`. Then they [refresh the index first](/guide/consistency#how-read-side-refresh-works). Elasticsearch scripts can't read `_seq_no` or `_primary_term`, so a script can't compare against a caller-supplied version.

#### Patch the documents that update-by-query skipped

The exception says how many documents were skipped, not which ones. Let the script write a marker, and leave out the documents that have it:

```csharp
string run = Guid.NewGuid().ToString("N");
var patch = new ScriptPatch("ctx._source.viewCount++; ctx._source.lastRun = params.run;")
{
    Params = new Dictionary<string, object> { ["run"] = run }
};

// If this throws a VersionConflictDocumentException, the same call patches only the documents that were skipped.
await repository.PatchAllAsync(q => q.FieldNotEquals(p => p.LastRun, run), patch, o => o.ImmediateConsistency());
```

The marker has to be a property of the entity, or the next `SaveAsync` drops it, and a searchable field of the index. You don't need one when the patch changes the field that the query filters on, because a patched document then no longer matches. Without either, only repeat a script that does no harm when it runs twice on a document.

## Retry Options

`o.Retry(n)` allows n retries after the first attempt. What is retried depends on the path:

- **`AddAsync`/`SaveAsync`/`RemoveAsync`, and patches by ID**: documents rejected with 429 or 503, or because the index is blocked for writes (unless a save or remove checks the version). Default **10**, but only the first starts later than 30 seconds after the first request. See [Automatic Retry Behavior](/guide/crud-operations#automatic-retry-behavior).
- **Update API** (Script/Partial patches): version conflicts, on the server (`retry_on_conflict = n`). Default **10**.
- **JsonPatch, ActionPatch and pipeline Partial patches**: version conflicts and failed reads too. The documents that failed are read, changed and written again together. Default **10**, with a delay that doubles from 50 ms up to 2 seconds and the same time limit of 30 seconds.
- **ScriptPatch with a default pipeline**: version conflicts, with the same default, delay and time limit. The index is refreshed first, because update-by-query finds the document by searching.
- **Delete-by-query**: version conflicts, with n more passes (default 10) and no delay between them.
- **Update-by-query for a whole query** (`PatchAllAsync` with a ScriptPatch, no cache and no runtime fields): never retried.

A write that may have been applied, for example after a timeout or a 502, is never sent again, and an `ActionPatch` callback that throws runs once.

::: warning Changed behavior
A JsonPatch, ActionPatch or pipeline Partial patch of one ID used the repository's resilience policy, by default 3 attempts with a delay that starts at 1 second. It now retries like every other write, 10 times by default, and a custom resilience policy (`IElasticConfiguration.ResiliencePolicyProvider`) no longer applies to it. `Retry(n)` used to be the number of attempts there. It is now the number of retries, so `Retry(3)` makes up to four attempts and `Retry(0)` makes one.
:::

## Handling Version Conflicts

```csharp
try
{
    await repository.SaveAsync(employee);
}
catch (VersionConflictDocumentException)
{
    // Someone else changed the document. Re-read and decide what to do.
}
```

### Retry pattern

Re-read **without the cache** on each attempt, so you don't keep retrying with the same stale version:

```csharp
public async Task<Employee> UpdateWithRetryAsync(string id, Action<Employee> update, int maxAttempts = 5)
{
    for (int attempt = 1; ; attempt++)
    {
        var employee = await repository.GetByIdAsync(id, o => o.Cache(false))
            ?? throw new DocumentNotFoundException(id);

        update(employee);

        try
        {
            return await repository.SaveAsync(employee);
        }
        catch (VersionConflictDocumentException) when (attempt < maxAttempts)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(50 * Math.Pow(2, attempt) + Random.Shared.Next(25)));
        }
    }
}
```

### Server-side updates

When you don't need to compare against a version you read (for example a counter), let Elasticsearch apply the change to the latest document:

```csharp
await repository.PatchAsync(id, new ScriptPatch("ctx._source.counter++"));
```

This is last-write-wins at the document level. Elasticsearch re-runs the script on the latest document on conflict (up to `Retry(n)` times). If the retries run out, `VersionConflictDocumentException` is thrown.

## Skipping the Version Check

```csharp
await repository.SaveAsync(employee, o => o.SkipVersionCheck());
```

::: warning VersionCheck(bool) is obsolete
Up to 8.0.1, `VersionCheck(bool)` did the opposite of what its parameter says. It now does what it says and gives a compiler warning, so replace it when you upgrade:

- `VersionCheck(false)` used to keep the check. It now **overwrites the stored document without checking**. If you want to skip the check, use `SkipVersionCheck()`. Otherwise remove the call, because the check is on by default.
- `VersionCheck(true)` used to skip the check. It now checks. Use `SkipVersionCheck()` if you relied on skipping it.
:::

`SkipVersionCheck()` applies to `SaveAsync`, to `RemoveAsync(document)` and to JsonPatch, ActionPatch and pipeline Partial patches, by ID or by query.

### Removing a document you read earlier

::: warning Changed behavior
`RemoveAsync(document)` used to delete whatever was stored. It now throws `VersionConflictDocumentException` when the stored document changed after you read your copy, including when you changed it yourself with a patch.
:::

This is the case to look for when you upgrade:

```csharp
var employee = await repository.GetByIdAsync(id);
await repository.PatchAsync(id, new ScriptPatch("ctx._source.status = 'closed'"));

// The patch changed the stored version, but not the one in your copy
await repository.RemoveAsync(employee); // throws VersionConflictDocumentException

// Remove it whatever its version is
await repository.RemoveAsync(employee.Id);
```

`SaveAsync` sets the new version on the document you pass, so saving and then removing the same instance works.

### When to skip it

Skip the check only when lost updates are acceptable: trusted imports, migrations, or genuine last-write-wins data.

## Bulk Operations and Partial Failures

When saving, patching or removing several versioned documents in one call, some may succeed while others conflict:

1. **Successful documents** are fully processed: versions updated, events fired, cache populated (patches invalidate it), notifications sent.
2. **Conflicting documents** are left untouched in Elasticsearch and removed from the cache, so the next read gets the stored version.
3. A `VersionConflictDocumentException` is thrown after the successes are processed.

```csharp
try
{
    await repository.SaveAsync(employees);
}
catch (VersionConflictDocumentException ex)
{
    // Successful documents were saved and notified. Re-fetch and retry the rest.
    _logger.LogWarning(ex, "Some documents had version conflicts");
}
```

## Indexes Without Sequence Numbers (Elasticsearch 9.4+)

Elasticsearch 9.4 disables sequence numbers by default (`index.disable_sequence_numbers=true`, a final setting) for new **time_series data stream backing indexes**. On those indexes:

- Writes and searches return the sentinel values `_seq_no: -2, _primary_term: 0`. A read by ID returns neither.
- Writes with `if_seq_no` fail with HTTP **400** (`o_c_c_not_supported_exception`), not 409.
- The Update API fails with HTTP 400 (`update_not_supported_exception`).
- Update-by-query and delete-by-query run with no conflict detection.

So what happens to a document depends on where you got it:

- **From an add, save or search**: `SaveAsync` and `RemoveAsync(document)` throw `DocumentVersioningNotSupportedException`, because Elasticsearch would accept the sentinel values as a write without any check. It is never retried.
- **From `GetByIdAsync` or `GetByIdsAsync`**: its `Version` is `0:0`. `SaveAsync` fails with a `DocumentException` (HTTP 400), and `RemoveAsync(document)` deletes **without a check**.

A patch that reads the document first (`JsonPatch`, `ActionPatch`, pipeline `PartialPatch`) also throws `DocumentVersioningNotSupportedException`.

**`IVersioned` repositories aren't supported on such indexes.** Either don't implement `IVersioned` for time-series data, or set `index.disable_sequence_numbers: false` in the index template. Standard and logsdb indexes keep sequence numbers. They may use `index.seq_no.index_options=doc_values_only` (9.1+), where OCC still works.

## Best Practices

1. Handle `VersionConflictDocumentException` wherever you call `SaveAsync` on an `IVersioned` type. Map it to HTTP 409 in APIs.
2. Retry by **re-reading** (bypass the cache) and re-applying the change. Use exponential backoff with jitter and a small attempt budget.
3. Prefer `ScriptPatch` for server-side changes that don't depend on a value you read.
4. Never rely on the `version` stored in `_source`.
5. Treat `Version` as an opaque string. Compare versions with `ElasticDocumentVersion` only for the same document in the same index.

## Next Steps

- [CRUD Operations](/guide/crud-operations) - Save operations with versioning
- [Patch Operations](/guide/patch-operations) - Patch concurrency behavior
- [Caching](/guide/caching) - Cache interaction
- [Troubleshooting](/guide/troubleshooting) - Diagnosing conflicts
