# Patch Operations

Foundatio.Repositories supports server-side updates and client-side patches. JSON, action and pipeline partial patches read the complete document before applying the change and saving it. This guide covers all patch types and their use cases.

## Overview

Patch operations allow you to:
- Update specific fields without loading the entire document
- Execute atomic updates (counters, arrays)
- Apply bulk updates efficiently
- Reduce network traffic and conflicts

## Automatic Date Tracking

For models implementing `IHaveDates`, all patch operations automatically set `UpdatedUtc` to the current time. This is consistent with how `AddAsync` and `SaveAsync` handle date tracking.

- **`UpdatedUtc`** is set automatically on every patch operation — no manual intervention needed
- **`CreatedUtc`** is not overwritten by patch operations under normal circumstances; it may be corrected if missing or invalid (for example, `DateTime.MinValue` or a future value), consistent with `SetDates` behavior
- Works across all patch types: `PartialPatch`, `ScriptPatch`, `JsonPatch`, and `ActionPatch`
- For `ScriptPatch`, the timestamp only moves forward. Elasticsearch compares it with the stored value, so a writer whose clock is behind cannot rewind `UpdatedUtc`. A missing or unparseable stored value is overwritten. `PartialPatch`, `JsonPatch`, and `ActionPatch` still assign the current time unconditionally

### Caller-provided UpdatedUtc

For `PartialPatch`, an explicitly supplied, non-null `updatedUtc` value skips automatic injection. For `ScriptPatch`, supplying the `updatedUtc` parameter skips the automatic timestamp assignment; your script must assign that parameter to the source field itself. This is logged at `Debug` level.

For `JsonPatch` and `ActionPatch`, `UpdatedUtc` is always set by the framework after applying your changes — matching `SaveAsync` semantics. If you need explicit control over the timestamp, use `ScriptPatch` or `PartialPatch`.

::: warning Stale timestamps on server-side retries
For `ScriptPatch` and `PartialPatch`, the `UpdatedUtc` timestamp is captured once when the request is built and is fixed for retries. If a version conflict causes Elasticsearch to retry the update, the retried write carries the **original timestamp**, not a fresh one. This means a document updated after several retries will have an `UpdatedUtc` that is slightly older than the actual commit time. For `JsonPatch` and `ActionPatch`, the timestamp is refreshed when a conflict causes the document to be re-read and the patch re-applied. Transient failures re-send the prepared document without changing its timestamp.

This matches `SaveAsync` behavior, where `SetDates` is called once before the Elasticsearch request. In most scenarios the retry window is milliseconds, but callers relying on `UpdatedUtc` for strict ordering or audit trails should be aware of this.
:::

### Custom Serialized Dates

The default automatic timestamp injected by single-document `JsonPatch`, `PartialPatch`, and `ScriptPatch` is a UTC ISO 8601 value. These values are added to a JSON node or script parameter separately from the target model member. A source converter on `UpdatedUtc` does not automatically control their representation. For example, a converter that requires epoch-millisecond numbers cannot read an automatically injected ISO string. Single JSON and pipeline partial patches can fail during deserialization; server-side patches can store a representation the model's converter cannot read.

Use one of these supported paths when the model requires another date representation:

- **`ActionPatch<T>`** sets dates on the typed model before native source serialization, so global and member-level date converters apply.
- **Batch `JsonPatch`** also sets typed model dates. This includes `PatchAllAsync` and `PatchAsync(Ids)` with more than one input ID. An input containing exactly one ID delegates to the single-document path. Values supplied in the JSON patch must still conform to the model's JSON contract.
- **`PartialPatch` with an explicit timestamp** uses the value you supply. Use the stored field name and the JSON representation the target member expects. An anonymous partial object's `DateTime` property does not inherit a converter attached to the target model's property.

```csharp
// Typed dates are serialized through Employee's configured member converters.
await repository.PatchAsync(id, new ActionPatch<Employee>(document =>
{
    document.Name = "Updated";
}));

// For an UpdatedUtc member whose stored representation is epoch milliseconds:
await repository.PatchAsync(id, new PartialPatch(new
{
    name = "Updated",
    updatedUtc = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
}));
```

For scripts, supply a parameter in the required stored representation and assign it explicitly in the script. Source member converters do not transform script assignments or parameters. These are existing representation boundaries; automatic injection does not support arbitrary target-member date converters.

### Custom Date Fields

Standard `IIdentity`, `IHaveCreatedDate`, `IHaveDates`, and `ISupportSoftDeletes` fields use the configured Elasticsearch inferrer with their concrete public implementation members. This honors `[JsonPropertyName]` and client field-name inference settings in standard mappings, required fields, timestamp selection, and patch date tracking. Renaming those members does not require custom repository overrides.

The default timestamp name is a literal root source member. For example, `[JsonPropertyName("updated.at")]` updates the JSON member `"updated.at"` and uses the script parameter `params['updated.at']`. Existing `GetUpdatedUtcFieldPath()` overrides retain their nested dot-path meaning, including inherited overrides; an override returning `"updated.at"` addresses the nested `updated` object's `at` member.

If your model uses custom date fields instead of `IHaveDates` (e.g., a nested `MetaData.DateUpdatedUtc` property), you can opt into automatic date tracking by overriding three virtual hooks on your repository:

```csharp
public class MyRepository : ElasticRepositoryBase<MyEntity>
{
    protected override bool HasDateTracking => true;

    protected override string GetUpdatedUtcFieldPath()
    {
        return InferField(d => ((IHaveDateMetaData)d).MetaData.DateUpdatedUtc);
    }

    protected override void SetDocumentDates(MyEntity document, TimeProvider timeProvider)
    {
        base.SetDocumentDates(document, timeProvider);

        if (document is IHaveDateMetaData metaDoc)
        {
            var utcNow = timeProvider.GetUtcNow().UtcDateTime;
            metaDoc.MetaData ??= new DateMetaData();

            if (metaDoc.MetaData.DateCreatedUtc is null
                || metaDoc.MetaData.DateCreatedUtc == DateTime.MinValue
                || metaDoc.MetaData.DateCreatedUtc > utcNow)
                metaDoc.MetaData.DateCreatedUtc = utcNow;

            metaDoc.MetaData.DateUpdatedUtc = utcNow;
        }
    }
}
```

| Hook | Purpose | Default Behavior |
|------|---------|-----------------|
| `HasDateTracking` | Gate for all date tracking logic | `true` when `T` implements `IHaveDates` |
| `GetUpdatedUtcFieldPath()` | Overrides return a nested dot-path for the updated timestamp | Returns the inferred literal `UpdatedUtc` source member name. Throws `RepositoryException` if `HasDateTracking` is `true` but no field path is available |
| `SetDocumentDates(T, TimeProvider)` | Sets date properties on the C# object (used by Add, Save, ActionPatch, JsonPatch bulk) | Sets `CreatedUtc` and `UpdatedUtc` on `IHaveDates` models |

The `ApplyDateTracking` overloads for `ScriptPatch`, `PartialPatch`, and `JsonNode` are also virtual and can be overridden for full control over how dates are injected into each patch type. For nested fields, the script parameter key uses the last segment of the field path (e.g., `dateUpdatedUtc` for `metaData.dateUpdatedUtc`).

## Patch Types

### PartialPatch

Update specific fields with new values:

```csharp
// Update single field
await repository.PatchAsync(id, new PartialPatch(new { Name = "John Smith" }));

// Update multiple fields
await repository.PatchAsync(id, new PartialPatch(new
{
    Name = "John Smith",
    Age = 32,
    Department = "Engineering"
}));

// Update nested object
await repository.PatchAsync(id, new PartialPatch(new
{
    Address = new { City = "Seattle", State = "WA" }
}));
```

### ScriptPatch

Use Elasticsearch Painless scripts for complex updates:

```csharp
// Increment a counter
await repository.PatchAsync(id, new ScriptPatch("ctx._source.viewCount++"));

// Increment with parameter
await repository.PatchAsync(id, new ScriptPatch("ctx._source.counter += params.amount")
{
    Params = new Dictionary<string, object> { ["amount"] = 5 }
});

// Conditional update
await repository.PatchAsync(id, new ScriptPatch(@"
    if (ctx._source.status == 'pending') {
        ctx._source.status = 'approved';
        ctx._source.approvedAt = params.now;
    }
")
{
    Params = new Dictionary<string, object> { ["now"] = DateTime.UtcNow }
});

// Array operations
await repository.PatchAsync(id, new ScriptPatch("ctx._source.tags.add(params.tag)")
{
    Params = new Dictionary<string, object> { ["tag"] = "featured" }
});

// Remove from array
await repository.PatchAsync(id, new ScriptPatch("ctx._source.tags.remove(ctx._source.tags.indexOf(params.tag))")
{
    Params = new Dictionary<string, object> { ["tag"] = "draft" }
});
```

### JsonPatch

RFC 6902 JSON Patch operations:

```csharp
using Foundatio.Repositories.Utility;

// Replace operation
var patch = new PatchDocument(
    new ReplaceOperation { Path = "name", Value = "John Smith" }
);
await repository.PatchAsync(id, new JsonPatch(patch));

// Multiple operations
var patch = new PatchDocument(
    new ReplaceOperation { Path = "name", Value = "John Smith" },
    new AddOperation { Path = "tags/-", Value = "senior" },
    new RemoveOperation { Path = "tempField" }
);
await repository.PatchAsync(id, new JsonPatch(patch));
```

#### JSON Patch Operations

| Operation | Description | Example |
|-----------|-------------|---------|
| `AddOperation` | Add value at path | `{ Path = "tags/-", Value = "new" }` |
| `RemoveOperation` | Remove value at path | `{ Path = "tempField" }` |
| `ReplaceOperation` | Replace value at path | `{ Path = "name", Value = "New Name" }` |
| `MoveOperation` | Move value from one path to another | `{ From = "oldPath", Path = "newPath" }` |
| `CopyOperation` | Copy value from one path to another | `{ From = "source", Path = "dest" }` |
| `TestOperation` | Test value at path (fails if not equal) | `{ Path = "status", Value = "active" }` |

### ActionPatch

Lambda-based patching for strongly-typed updates. Supports both `Action<T>` (always writes) and `Func<T, bool>` (conditional write based on return value):

```csharp
// Action<T> — always treated as a modification
await repository.PatchAsync(id, new ActionPatch<Employee>(e =>
{
    e.Name = "John Smith";
    e.Age = 32;
}));

// Func<T, bool> — return false to skip the write
bool modified = await repository.PatchAsync(id, new ActionPatch<Employee>(e =>
{
    if (e.Status == EmployeeStatus.Active)
        return false;

    e.Status = EmployeeStatus.Active;
    e.UpdatedBy = currentUserId;
    return true;
}));
```

::: tip
`ActionPatch` fetches the document, applies the lambda, and saves it. Without a default ingest pipeline, `PartialPatch` and `ScriptPatch` use the server-side Update API.
:::

## Return Values

All `PatchAsync` overloads return status information:

- **`PatchAsync(Id, ...)`** returns `Task<bool>` -- `true` if the document was modified, `false` if the operation was treated as a no-op.
  - For `PartialPatch` without a default ingest pipeline, Elasticsearch's automatic noop detection reports `false` when the update does not change any field values (e.g., setting a field to its current value). However, models implementing `IHaveDates` have `UpdatedUtc` injected automatically on partial updates, so most `PartialPatch` calls will return `true` unless date tracking is disabled or the caller explicitly supplies an `UpdatedUtc` value that does not change. With a default pipeline, the document is reindexed and a successful patch returns `true` even when the supplied values were unchanged.
  - For `ScriptPatch`, explicitly set `ctx.op = 'noop'` to signal a no-op; simply reassigning the same value in a script is treated as a modification by Elasticsearch. The automatic date tracking script is appended after your script, but Elasticsearch evaluates `ctx.op` at the end of execution — so `ctx.op = 'noop'` correctly prevents the write even with the appended timestamp assignment.
  - For `ActionPatch`, noop detection depends on the overload used. The `Func<T, bool>` overload respects the return value — `false` skips the Elasticsearch write entirely (no Index API call, no date tracking, no cache invalidation). The document is still fetched and the delegate executes, but the reindex step is avoided. The `Action<T>` overload always assumes the document was modified. Empty actions (no callbacks) return `false`.
  - For `JsonPatch`, operations always return `true` (the get-modify-reindex pattern always writes). Empty operations (no patches) return `false`.
- **`PatchAsync(Ids, ...)`** returns `Task<long>` -- the number of documents actually modified (excludes no-ops as reported by the backend).
- **`PatchAllAsync(...)`** returns `Task<long>` — the number of documents modified by the query.

Errors (document not found, version conflicts) throw exceptions rather than returning a status value. See [Error Handling](#error-handling) for details.

::: warning Noop Detection Limitations
- **Date tracking**: Models implementing `IHaveDates` have `UpdatedUtc` set automatically on partial updates. This injected timestamp change means `PartialPatch` will almost always report `true` even when no other field values changed.
- **Script patches**: Elasticsearch does not detect noops for script-based updates automatically. Your script must explicitly set `ctx.op = 'noop'` to signal a no-op. See [Script Noop Example](#script-noop-example) below.
- **JsonPatch**: Uses a get-modify-reindex pattern (Index API), so a write always occurs and `true` is always returned.
- **ActionPatch (`Action<T>`)**: The `Action<T>` overload always assumes the document was modified. Use the `Func<T, bool>` overload and return `false` from your function to skip the reindex step for unchanged documents.
:::

### Script Noop Example

Use `ctx.op = 'noop'` in your Painless script to conditionally skip the update. This works for both the Update API and update-by-query; the Update API also accepts `none`, but update-by-query does not. Elasticsearch evaluates `ctx.op` after the entire script executes, so placing it anywhere in the script works — even when automatic date tracking appends a timestamp assignment.

> **Note:** Use `==` for value equality in Painless. The `===` operator is also valid, but compares object identity for reference values. See the [Painless operator reference](https://www.elastic.co/docs/reference/scripting-languages/painless/painless-operators-boolean).

```csharp
// Only update if the value actually changes
bool modified = await repository.PatchAsync(id, new ScriptPatch(
    """
    if (ctx._source.status == params.newStatus) {
        ctx.op = 'noop';
    } else {
        ctx._source.status = params.newStatus;
    }
    """)
{
    Params = new Dictionary<string, object> { ["newStatus"] = "active" }
});

// modified == false when the document already had status == "active"
```

For bulk operations, noop documents are excluded from the modified count:

```csharp
long modifiedCount = await repository.PatchAsync(
    new Ids(id1, id2, id3),
    new ScriptPatch(
        """
        if (ctx._source.status == params.newStatus) {
            ctx.op = 'noop';
        } else {
            ctx._source.status = params.newStatus;
        }
        """)
    {
        Params = new Dictionary<string, object> { ["newStatus"] = "active" }
    });

// modifiedCount excludes documents that were already "active"
```

### ActionPatch Noop Detection

`ActionPatch` supports two modes — fire-and-forget with `Action<T>`, or explicit noop signaling with `Func<T, bool>`. The `Func<T, bool>` overload lets your action return `false` to signal a no-op. When all actions return `false`, the write to Elasticsearch is skipped entirely — no Index API call, no date tracking update, no cache invalidation. The document is still fetched and the delegate executes, but the expensive reindex step is avoided.

The `Action<T>` overload always assumes the document was modified (returns `true` internally). Use `Func<T, bool>` when you want to conditionally skip writes:

```csharp
// Action<T> — always treated as modified (backward compatible)
await repository.PatchAsync(id,
    new ActionPatch<Employee>(e => e.Name = "Alice"));

// Func<T, bool> — return false to skip the write when nothing changed
bool modified = await repository.PatchAsync(id,
    new ActionPatch<Employee>(e =>
    {
        if (String.Equals(e.Name, "Alice", StringComparison.Ordinal))
            return false;

        e.Name = "Alice";
        return true;
    }));

// modified == false when the employee's name was already "Alice"
```

For bulk operations (`PatchAsync(Ids, ...)` and `PatchAllAsync`), the same pattern applies — documents where all actions return `false` are skipped entirely and not sent to Elasticsearch.

## Patching Multiple Documents

### Patch by IDs

```csharp
var ids = new[] { "emp-1", "emp-2", "emp-3" };

// Partial patch
await repository.PatchAsync(ids, new PartialPatch(new { Department = "Engineering" }));

// Script patch
await repository.PatchAsync(ids, new ScriptPatch("ctx._source.reviewCount++"));
```

For multi-ID batches with a default ingest pipeline, `PartialPatch` reads known index and routing locations with a real-time multi-get. This includes ObjectId-based daily and monthly indexes, so an acknowledged write can be patched before a search refresh. IDs whose locations require discovery, such as custom time-series IDs or documents whose parent routing was not supplied, use search. A mixed batch keeps real-time reads for the resolvable IDs; only discovery depends on refreshed search data. The single-ID overload still requires a resolvable location.

For inputs containing multiple IDs, JSON and action patches use search even on a single index, including repository query and soft-delete filters. IDs missing or excluded from that initial selection are skipped. A selected document that disappears before a conflict re-read still causes `DocumentNotFoundException`, after successful patches are processed. A single-ID input and pipeline `PartialPatch` report missing documents. `PatchAllAsync` also uses search, but skips documents deleted while it runs.

Client-side patches read the full source before writing so fields outside the patch are preserved. Source includes and excludes do not restrict that internal read.

### Patch by Query (PatchAllAsync)

For `ISearchableRepository<T>`:

```csharp
// Update all matching documents
long updated = await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Department, "Sales"),
    new PartialPatch(new { Region = "West" }));

Console.WriteLine($"Updated {updated} documents");

// Increment counter for all matching
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Status, "active"),
    new ScriptPatch("ctx._source.loginCount++"));

// Conditional bulk update
await repository.PatchAllAsync(
    q => q.DateRange(null, DateTime.UtcNow.AddDays(-30), e => e.LastLoginUtc),
    new ScriptPatch(@"
        ctx._source.status = 'inactive';
        ctx._source.deactivatedAt = params.now;
    ")
    {
        Params = new Dictionary<string, object> { ["now"] = DateTime.UtcNow }
    });
```

## Patch Options

```csharp
// Immediate consistency
await repository.PatchAsync(id, patch, o => o.ImmediateConsistency());

// Skip the version check on the write (JsonPatch, ActionPatch and pipeline PartialPatch, single or batch)
await repository.PatchAsync(id, patch, o => o.SkipVersionCheck());

// Only patch if the stored document still has the version you read (PatchAsync(id) only)
await repository.PatchAsync(id, patch, o => o.IfVersion(employee.Version));

// Change the retry budget: n retries after the first attempt (default 10). Retry(0) fails fast.
await repository.PatchAsync(id, patch, o => o.Retry(3));

// Disable notifications
await repository.PatchAsync(id, patch, o => o.Notifications(false));
```

## Common Patterns

### Counter Increment

```csharp
// Atomic increment
await repository.PatchAsync(id, new ScriptPatch("ctx._source.viewCount++"));

// Increment by amount
await repository.PatchAsync(id, new ScriptPatch("ctx._source.balance += params.amount")
{
    Params = new Dictionary<string, object> { ["amount"] = 100.00m }
});

// Decrement with floor
await repository.PatchAsync(id, new ScriptPatch(@"
    ctx._source.stock = Math.max(0, ctx._source.stock - params.quantity)
")
{
    Params = new Dictionary<string, object> { ["quantity"] = 5 }
});
```

### Array Manipulation

```csharp
// Add to array
await repository.PatchAsync(id, new ScriptPatch("ctx._source.tags.add(params.tag)")
{
    Params = new Dictionary<string, object> { ["tag"] = "featured" }
});

// Add if not exists
await repository.PatchAsync(id, new ScriptPatch(@"
    if (!ctx._source.tags.contains(params.tag)) {
        ctx._source.tags.add(params.tag);
    }
")
{
    Params = new Dictionary<string, object> { ["tag"] = "featured" }
});

// Remove from array
await repository.PatchAsync(id, new ScriptPatch(@"
    if (ctx._source.tags.contains(params.tag)) {
        ctx._source.tags.remove(ctx._source.tags.indexOf(params.tag));
    }
")
{
    Params = new Dictionary<string, object> { ["tag"] = "draft" }
});

// Clear array
await repository.PatchAsync(id, new ScriptPatch("ctx._source.tags.clear()"));
```

### Conditional Updates

```csharp
// Update only if condition is met
await repository.PatchAsync(id, new ScriptPatch(@"
    if (ctx._source.status == params.expectedStatus) {
        ctx._source.status = params.newStatus;
        ctx._source.statusChangedAt = params.now;
    }
")
{
    Params = new Dictionary<string, object>
    {
        ["expectedStatus"] = "pending",
        ["newStatus"] = "approved",
        ["now"] = DateTime.UtcNow
    }
});

// Increment only if below threshold
await repository.PatchAsync(id, new ScriptPatch(@"
    if (ctx._source.failureCount < params.maxFailures) {
        ctx._source.failureCount++;
    } else {
        ctx._source.status = 'blocked';
    }
")
{
    Params = new Dictionary<string, object> { ["maxFailures"] = 5 }
});
```

### Timestamp Updates

`UpdatedUtc` is set automatically for models implementing `IHaveDates` (see [Automatic Date Tracking](#automatic-date-tracking) above). For custom timestamp fields that are not part of `IHaveDates`, you can set them manually:

```csharp
// Update a custom timestamp field
await repository.PatchAsync(id, new ScriptPatch("ctx._source.lastAccessedAt = params.now")
{
    Params = new Dictionary<string, object> { ["now"] = DateTime.UtcNow }
});
```

### Nested Object Updates

```csharp
// Update nested field
await repository.PatchAsync(id, new ScriptPatch("ctx._source.address.city = params.city")
{
    Params = new Dictionary<string, object> { ["city"] = "Seattle" }
});

// Update entire nested object
await repository.PatchAsync(id, new PartialPatch(new
{
    Address = new
    {
        Street = "123 Main St",
        City = "Seattle",
        State = "WA",
        Zip = "98101"
    }
}));
```

## Cache Behavior

::: warning Important
Server-side patches invalidate cache by document ID. Client-side JSON, action and pipeline partial patches also pass the patched document to custom invalidation overrides. The repository does not infer arbitrary custom cache keys or supply the document's previous field values to those overrides.
:::

```csharp
// This invalidates cache by ID
await repository.PatchAsync(id, patch);

// But if you cached by email:
var employee = await repository.FindOneAsync(
    q => q.FieldEquals(e => e.Email, email),
    o => o.Cache($"employee:email:{email}"));

// And then patch the email:
await repository.PatchAsync(id, new PartialPatch(new { Email = "new@example.com" }));

// The cache key "employee:email:old@example.com" is NOT invalidated
```

**Solution:** Use a document-based `InvalidateCacheAsync` override for client-side patches, or manually invalidate keys that depend on previous values:

```csharp
await repository.PatchAsync(id, patch);
await repository.InvalidateCacheAsync($"employee:email:{oldEmail}");
```

## Soft Delete Behavior

Single-ID patches work regardless of soft delete status. Query-based patches and multi-ID reads that locate documents through search apply the configured soft-delete filtering:

```csharp
// This will patch even if document is soft-deleted
await repository.PatchAsync(id, patch);

// PatchAllAsync respects SoftDeleteQueryMode for finding documents
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Status, "pending"),
    patch);  // Only patches non-deleted documents by default

// Include soft-deleted in bulk patch
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Status, "pending"),
    patch,
    o => o.IncludeSoftDeletes());
```

## Error Handling

```csharp
try
{
    await repository.PatchAsync(id, patch);
}
catch (DocumentNotFoundException ex)
{
    // Document doesn't exist
    Console.WriteLine($"Document {ex.Id} not found");
}
catch (VersionConflictDocumentException ex)
{
    // Concurrent modification (if version checking enabled)
    Console.WriteLine($"Version conflict: {ex.Message}");
}
```

### Exception Types by Patch Type

All patch types can throw `DocumentNotFoundException` (HTTP 404) or `VersionConflictDocumentException` (HTTP 409). Other Elasticsearch errors produce a `DocumentException`.

| Patch Type | 404 (Not Found) | 409 (Version Conflict) | Notes |
|------------|-----------------|------------------------|-------|
| `PartialPatch` | `DocumentNotFoundException` | `VersionConflictDocumentException` | Update API with `retry_on_conflict` (with a default pipeline: get, merge, index) |
| `ScriptPatch` | `DocumentNotFoundException` | `VersionConflictDocumentException` | Update API with `retry_on_conflict`, or update-by-query with a default pipeline; `IfVersion` fails on a conflict without retrying it |
| `JsonPatch` | `DocumentNotFoundException` | `VersionConflictDocumentException` | Fetches document, applies patch, then indexes |
| `ActionPatch` | `DocumentNotFoundException` | `VersionConflictDocumentException` | Fetches document, applies lambda, then indexes |

::: tip
Without a default pipeline, `ScriptPatch` and `PartialPatch` execute on the Elasticsearch node via the Update API. On a conflict, Elasticsearch re-applies them to the latest document up to `o.Retry(n)` times (default 10) without a round trip. `JsonPatch` and `ActionPatch` perform a client-side fetch-mutate-index cycle. On a conflict the document is re-read and the patch re-applied (see [Automatic Retry Behavior](#automatic-retry-behavior)). With `o.IfVersion(version)`, a changed document throws `VersionConflictDocumentException` instead.
:::

### Concurrency semantics

For `IVersioned` entities, patches never lose a concurrent change: a patch that loses a race is re-applied to the latest document. They're last-write-wins **for the fields they change**, not for your whole copy of the document. JSON, action and pipeline partial patches on entities that **don't** implement `IVersioned` have no conflict protection (see below):

- **Update API (Script/Partial):** Elasticsearch re-runs the update on the latest document (`retry_on_conflict`).
- **JsonPatch/ActionPatch/pipeline PartialPatch:** for `IVersioned` entities, the write is checked against the version the patch read, so a concurrent change is detected and the patch is re-applied on a fresh read. `SkipVersionCheck()` writes without the check. For entities that don't implement `IVersioned` there is no check, and a change made between the read and the write is silently overwritten.
- **Batch JsonPatch/ActionPatch/pipeline PartialPatch (`PatchAsync(ids)`, `PatchAllAsync`):** conflicting documents are re-read together with one multi-get, re-patched and re-written in one bulk request per round. Transient failures are re-sent unchanged. `PatchAllAsync` skips documents deleted in the meantime. `PatchAsync(ids)` reports selected documents that disappear during a retry; its initial JSON/action search skips unmatched or filtered IDs, as described in [Patch by IDs](#patch-by-ids).
- **`PatchAllAsync` ScriptPatch:** uses the bulk Update API per batch by default. `o.UseUpdateByQuery()` (cache disabled) uses update-by-query instead, which skips documents changed after its snapshot and throws unless `o.ProceedOnQueryConflicts()`. With a default pipeline, each document is patched by update-by-query on its id so the pipeline runs.
- **Expected version (`IfVersion`):** supported only by `PatchAsync(id)`, for any entity. Every attempt (including transient retries) sends `if_seq_no`/`if_primary_term` from the expected version (script and partial patches leave out `retry_on_conflict`); JSON and action patches compare the version they read and never re-read. It's rejected with `SkipVersionCheck()`, for script patches with a default pipeline, by `PatchAsync(ids)` for any number of ids, and by `AddAsync`/`SaveAsync`/`RemoveAsync`/`RemoveAllAsync`.
- **Pipeline ScriptPatch batches** (`PatchAsync(ids)`/`PatchAllAsync` with a default pipeline) send one update-by-query request per document, because the Update API can't run ingest pipelines. Each request disables its own refresh. Before retrying conflicts, the repository refreshes the affected indexes so the next snapshot sees current versions, even with eventual consistency. The final refresh follows the requested consistency, including after per-document write failures. Prefer a PartialPatch, JSON or action patch (which are batched) when the pipeline must run on many documents.

Pipeline `ScriptPatch` selection uses a search snapshot even for `PatchAsync(id)`. An acknowledged write that has not become searchable can be reported as missing, and a script can evaluate against an older searchable version. When the patch must see a preceding write, wait for that write's refresh before patching, for example by using `Consistency.Wait` on the write. The patch's final refresh does not make its initial selection real-time. Known-location pipeline `PartialPatch` uses real-time reads; multi-ID JSON/action patches still use search selection as described above.

A synchronous pipeline script response must contain consistent, nonnegative integer `total`, `updated`, `deleted`, and `version_conflicts` counters. Missing, unreadable, negative, or contradictory counters leave the outcome unknown. The repository throws without replaying that request and invalidates/notifies the attempted ID as a refresh hint. Ambiguous transport failures follow the same rule; the notification does not prove that the write applied. Unknown outcomes do not invoke the success-only `UpdateCallback`; confirmed changes retain that callback even when other writes fail. The native transport can lose the distinction between local request serialization and response decoding, so a local serialization failure can conservatively invalidate that attempted ID too. IDs whose requests were never attempted receive no such hint. Definitive missing/no-op results and known request rejections keep their normal behavior.

For opt-in asynchronous update-by-query, completed counts come from the final response, not interim task progress. All required counters must be readable, nonnegative integers within `Int64` range, and their affected-count sum must not overflow. Missing or invalid counters leave the outcome unknown: the repository sends query-level refresh notifications and throws `DocumentException`, without reporting zero or resubmitting the task. See [Notifications](/guide/message-bus#patch-notification-behavior) for notification scope.

Successful documents are invalidated in the cache and notified as each batch completes. Documents still failing after the retry budget are reported at the end; see [Failure handling](/guide/versioning#failure-handling) for exception types and diagnostics. Make scripts idempotent when an operation may be retried or run in parallel.

`PatchAllAsync` reads its batches from a point-in-time snapshot, or a scroll snapshot when `SnapshotPaging()` is supplied. A refresh between batches cannot move an already-patched document past the cursor and patch it again. Multi-ID client-side patches that locate documents by search also use snapshot paging, so large ID sets do not exceed the offset result window. Daily and monthly indexes can locate caller-assigned IDs through this multi-ID search path; the single-ID overload still requires an ID from which the index can be resolved.

Multi-ID JSON/action patches process one search page at a time, using `PageLimit` or a default batch size of 500. Each page is patched and its successful IDs are notified before the next page is read. Failures are summarized across batches and thrown after later successful batches have been processed, without retaining all loaded documents in memory.

Multi-ID pipeline `PartialPatch` uses the same batch-size option for real-time reads and bulk writes. It writes full batches of known locations before discovering unresolved locations, retaining only a bounded group of documents between requests. Small mixed inputs can share one bulk write. The discovery snapshot starts after those earlier writes; real-time success, missing, and failure results remain authoritative for their locations across the whole operation. Overlapping routed and unrouted inputs do not patch the same discovered location twice. Successful IDs are notified and passed to `UpdateCallback` after each written batch, with failures reported after the remaining batches.

Batches bound retained document data, but add read and bulk requests compared with accumulating the entire selection. A larger `PageLimit` reduces request overhead at the cost of retaining larger batches. Choose the limit using representative document sizes, concurrency, and backend latency; smaller batches do not guarantee lower elapsed time or fewer garbage collections.

With a default pipeline, `PartialPatch` recursively merges JSON objects before reindexing. Fields omitted from a nested object remain intact; arrays and scalar values replace the corresponding value, matching the Update API's merge behavior.

See [Versioning](/guide/versioning#concurrency-model-per-operation) for the full table.

### Automatic Retry Behavior

Client-side patch reads request the complete `_source`, overriding included or excluded fields on the query or command options so projections do not discard unpatched model properties. The read and write still use `T` and its configured source serializer contract. Unmodeled fields survive only when that contract retains them, for example through native extension data such as `[JsonExtensionData]`. The caller's query and options are not changed.

For `PatchAsync(Ids, ...)`, repeated `(ID, routing)` pairs are patched once. The same ID with different routing values can identify different documents, so both requests are retained. When the repository searches to locate documents, explicit routing still limits which matching documents are patched.

- `o.Retry(n)` means n retries after the first attempt on every patch path (default 10): `retry_on_conflict = n` on the Update API, and up to n re-read-and-re-apply rounds for JSON, action and pipeline partial patches.
- Transient errors (HTTP 429, 503 responses containing an Elasticsearch error type, and requests that were never sent) are retried within the same budget with exponential backoff and jitter. A failed transport ping can establish that no write was sent, allowing transient ping failures to retry. HTTP 502/504, unstructured gateway 503 responses and timeouts from an actual write remain terminal because its outcome is uncertain. Authentication failures and `DocumentNotFoundException` are not retried.
- With `IfVersion`, every attempt (including transient retries) is sent with the expected version and the document is never re-read.
- Models retain their configured JSON contracts, including explicit `IVersioned.Version` implementations and `[JsonIgnore]`. After a client-side patch, the repository restores the token captured with the read, so a JSON field cannot replace the concurrency token used for the write. Independent business properties named `Version`, such as `MigrationState.Version`, and nested version fields can be patched normally.
- Conflicts are logged at Warning level with the expected and current versions; retry rounds at Information level; an exhausted budget at Error level.
## Performance Considerations

### Use ScriptPatch for Atomic Operations

```csharp
// Good: Atomic increment
await repository.PatchAsync(id, new ScriptPatch("ctx._source.counter++"));

// Less efficient: Fetch, modify, save
var doc = await repository.GetByIdAsync(id);
doc.Counter++;
await repository.SaveAsync(doc);  // Risk of lost updates
```

### Batch Updates with PatchAllAsync

```csharp
// Good: Single bulk operation
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Department, "Sales"),
    new PartialPatch(new { Region = "West" }));

// Less efficient: Individual patches
var employees = await repository.FindAsync(q => q.FieldEquals(e => e.Department, "Sales"));
foreach (var emp in employees.Documents)
{
    await repository.PatchAsync(emp.Id, new PartialPatch(new { Region = "West" }));
}
```

### Cache Invalidation

Patch operations handle cache invalidation differently depending on whether the full document is available:

**Document-based invalidation** (supports custom `InvalidateCacheAsync` overrides):
- Client-side patches (`JsonPatch`, `ActionPatch` and `PartialPatch` with a default pipeline) in `PatchAsync(id)`, `PatchAsync(Ids)` and `PatchAllAsync`: the change hook passes patched documents to `InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<T>>)` before raising `DocumentsChanged`, enabling custom cache key strategies based on document properties. Original documents are not supplied.

**ID-based invalidation** (removes cache entries by document ID only):
- `ScriptPatch`, and `PartialPatch` without a default pipeline — all paths: execute server-side on Elasticsearch; the modified document is never returned to the client.

::: warning ID-Based Invalidation Limitation
For server-side patches, `InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<T>>)` receives an empty collection, so overrides cannot compute cache keys from document properties. The built-in invalidation removes standard ID-based cache entries.
:::

## Notifications

Patch operations publish `EntityChanged` messages (with `ChangeType.Saved`) to the message bus and fire the in-process `DocumentsChanged` event when documents are modified. The behavior varies by patch type and method.

### PatchAsync (Single Document)

All patch types publish an `EntityChanged` message with the document's ID when the patch modifies the document:

```csharp
await repository.PatchAsync(id, new ScriptPatch("ctx._source.name = 'Changed';"));
// EntityChanged { Type = "Employee", Id = "<id>", ChangeType = Saved }
```

No-op patches (e.g., `ScriptPatch` with `ctx.op = 'noop'`, `ActionPatch` returning `false`, or empty operations) do **not** send notifications.

::: warning DocumentsChanged fires with an empty document list for server-side patches
`ScriptPatch` and `PartialPatch` without a default pipeline are applied by Elasticsearch, so the modified document is not available client-side: `DocumentsChanged` fires but `args.Documents` is **empty**, as it is for `PatchAllAsync` with `UseUpdateByQuery()`. Patches applied client-side (`JsonPatch`, `ActionPatch` and `PartialPatch` with a default pipeline) pass the patched documents in `args.Documents` for `PatchAsync(id)`, `PatchAsync(Ids)` and each `PatchAllAsync` batch.
:::

### PatchAsync (Multi-ID)

`PatchAsync(Ids, ...)` behavior depends on the patch type:

- **`ScriptPatch` / `PartialPatch`**: Sends one `EntityChanged` message **per modified ID**. IDs that result in a noop (e.g., `ScriptPatch` with `ctx.op = 'noop'`) are excluded from notifications:

```csharp
await repository.PatchAsync(new Ids(id1, id2, id3), new ScriptPatch("ctx._source.name = 'Changed';"));
// EntityChanged { Type = "Employee", Id = "<id1>", ChangeType = Saved }
// EntityChanged { Type = "Employee", Id = "<id2>", ChangeType = Saved }
// EntityChanged { Type = "Employee", Id = "<id3>", ChangeType = Saved }
```

- **`JsonPatch` / `ActionPatch<T>`**: Same as above. Patches are applied in memory and written in grouped rounds; noop and missing IDs are excluded from notifications, and documents that were patched are notified before the exception for the failed ones is thrown.

An input containing exactly one ID behaves like `PatchAsync(id, ...)`.

### PatchAllAsync (Query-Based)

`PatchAllAsync` sends one `EntityChanged` message **per modified ID**, per batch as documents are processed, for every patch type. The only exception is an opt-in update-by-query (`o.UseUpdateByQuery()` with a `ScriptPatch` and caching disabled), which doesn't know which documents changed:

| Path | Query Type | Notification Behavior |
|------|------------|----------------------|
| Default (all patch types) | Any query | One `EntityChanged` message **per modified ID** |
| `UseUpdateByQuery()` | Query with explicit IDs | One `EntityChanged` message **per ID** |
| `UseUpdateByQuery()` | Filter-only query (no IDs) | One `EntityChanged` message with `Id = null` (type-level notification) |

::: info Per-batch delivery
Notifications are sent incrementally per batch as documents are processed, not after the entire operation completes. Subscribers may see `EntityChanged` messages arriving while the operation is still processing later batches. Design subscribers to be idempotent.
:::

```csharp
// Opt-in update-by-query with a filter-only query: sends a single type-level notification (Id = null)
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Department, "Sales"),
    new ScriptPatch("ctx._source.region = 'West'"),
    o => o.UseUpdateByQuery());
// EntityChanged { Type = "Employee", Id = null, ChangeType = Saved }

// Default batch path with a filter-only query: sends per-ID notifications for modified documents
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Department, "Sales"),
    new ActionPatch<Employee>(e => { e.Region = "West"; }));
// EntityChanged { Type = "Employee", Id = "<id1>", ChangeType = Saved }
// EntityChanged { Type = "Employee", Id = "<id2>", ChangeType = Saved }
// ...
```

::: warning Type-level notifications apply only to update-by-query
Only `PatchAllAsync` with `o.UseUpdateByQuery()` and a filter-only query (no explicit IDs) sends a single `EntityChanged` message with `Id = null`. If your subscriber needs specific document IDs, don't opt into update-by-query, or include explicit IDs in the query.
:::

### DocumentsSaving / DocumentsSaved Events

Unlike `SaveAsync`, patch operations do **not** fire `DocumentsSaving` or `DocumentsSaved` events. Only `DocumentsChanged` is fired. This is important if you have handlers on those events expecting to see patched documents.

### Suppressing Notifications

```csharp
await repository.PatchAsync(id, patch, o => o.Notifications(false));
await repository.PatchAllAsync(q => q, patch, o => o.Notifications(false));
```

See [Message Bus](/guide/message-bus) for full details on `EntityChanged` subscriptions, `BeforePublishEntityChanged`, and notification configuration.

### Soft Delete Detection on Patches

Patch operations do **not** detect soft-delete transitions (`IsDeleted: false → true`). The `ChangeType` for a patch is always `Saved`, even if the patch sets `IsDeleted = true`. Soft-delete transition detection requires `OriginalsEnabled` and only works with `SaveAsync`.

## Next Steps

- [CRUD Operations](/guide/crud-operations) - Full document operations
- [Caching](/guide/caching) - Cache behavior with patches
- [Soft Deletes](/guide/soft-deletes) - Patch behavior with soft deletes
- [Message Bus](/guide/message-bus) - Notification subscriptions and configuration
