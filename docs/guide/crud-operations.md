# CRUD Operations

This guide covers the core Create, Read, Update, and Delete operations in Foundatio.Repositories.

## Adding Documents

### Add Single Document

```csharp
var employee = new Employee
{
    Name = "John Doe",
    Email = "john@example.com",
    Age = 30
};

var result = await repository.AddAsync(employee);
Console.WriteLine($"Created with ID: {result.Id}");
```

The repository automatically:
- Generates an ID if not provided
- Sets `CreatedUtc` and `UpdatedUtc` (if `IHaveDates`)
- Validates the document (if validation is configured)
- Publishes `EntityChanged` notification (if message bus is configured)

### Add Multiple Documents

```csharp
var employees = new List<Employee>
{
    new Employee { Name = "John Doe", Age = 30 },
    new Employee { Name = "Jane Smith", Age = 28 }
};

await repository.AddAsync(employees);
```

### Add with Options

```csharp
// Immediate consistency - wait for index refresh
var employee = await repository.AddAsync(entity, o => o.ImmediateConsistency());

// Disable notifications
await repository.AddAsync(entity, o => o.Notifications(false));

// Enable caching
await repository.AddAsync(entity, o => o.Cache());

// Combine options
await repository.AddAsync(entity, o => o
    .ImmediateConsistency()
    .Cache()
    .Notifications(false));
```

## Reading Documents

### Get by ID

```csharp
var employee = await repository.GetByIdAsync("employee-123");
if (employee == null)
{
    Console.WriteLine("Employee not found");
}
```

### Get Multiple by IDs

```csharp
var ids = new[] { "emp-1", "emp-2", "emp-3" };
var employees = await repository.GetByIdsAsync(ids);
Console.WriteLine($"Found {employees.Count} employees");
```

When Elasticsearch can't read a document, for example because its index is closed or its shard is unavailable, `GetByIdsAsync` logs a warning and omits the document. That looks the same as a document that doesn't exist. If a missing document leads to a delete or an authorization decision, use `ThrowOnMultiGetErrors()` to get a `DocumentException` instead:

```csharp
var employees = await repository.GetByIdsAsync(ids, o => o.ThrowOnMultiGetErrors());
```

- Documents that don't exist are still omitted.
- Time-series and parent/child repositories look for remaining IDs with a fallback search. The error is thrown only if that search doesn't find the document. The search must also be complete: an unavailable index, a failed shard or a timeout throws.
- An index that doesn't exist has no documents, so its IDs are omitted too. That covers daily and monthly indexes that retention removed, and repositories that don't have an index yet. If a `BeforeQuery` handler limits the fallback search to several indexes and one of them doesn't exist, the call throws, because Elasticsearch then searches none of them.
- The option doesn't bypass cached documents or make the fallback search real-time.
- The exception's `Data["MultiGetErrors"]` has every read error as an `IReadOnlyCollection<MultiGetError>`; the message lists the first ten. It isn't set when the fallback search itself fails.

### Get All Documents

```csharp
var results = await repository.GetAllAsync();
Console.WriteLine($"Total: {results.Total}");

foreach (var employee in results.Documents)
{
    Console.WriteLine($"- {employee.Name}");
}
```

### Check Existence

```csharp
bool exists = await repository.ExistsAsync("employee-123");
```

### Count Documents

```csharp
long count = await repository.CountAsync();
```

### Read with Options

```csharp
// With caching
var employee = await repository.GetByIdAsync(id, o => o.Cache());

// Include soft-deleted documents
var employee = await repository.GetByIdAsync(id, o => o.IncludeSoftDeletes());

// Select specific fields
var employee = await repository.GetByIdAsync(id, o => o
    .Include(e => e.Name)
    .Include(e => e.Email));
```

## Updating Documents

### Save (Full Update)

```csharp
var employee = await repository.GetByIdAsync(id);
employee.Name = "John Smith";
employee.Age = 31;

await repository.SaveAsync(employee);
```

The repository automatically:
- Updates `UpdatedUtc` (if `IHaveDates`)
- Checks the document's `Version` against Elasticsearch and throws `VersionConflictDocumentException` if it changed since you read it (if `IVersioned`). See [Versioning](/guide/versioning).
- Invalidates cache
- Publishes `EntityChanged` notification

::: tip Consistent Date Tracking
All write operations — `AddAsync`, `SaveAsync`, and all patch types (`PatchAsync`, `PatchAllAsync`) — automatically set `UpdatedUtc` for models implementing `IHaveDates`. `CreatedUtc` is set on initial creation and is not changed by later operations unless the existing value is missing or invalid (for example, `DateTime.MinValue` or a timestamp in the future). For `ScriptPatch` and `PartialPatch`, if you explicitly provide the `updatedUtc` field, the framework respects your value. `JsonPatch` and `ActionPatch` always overwrite `UpdatedUtc`, matching `SaveAsync` semantics.
:::

### Save Multiple Documents

```csharp
var employees = await repository.GetByIdsAsync(ids);
foreach (var emp in employees)
{
    emp.Department = "Engineering";
}

await repository.SaveAsync(employees);
```

### Save with Options

```csharp
// Skip version check (last write wins; can overwrite concurrent changes)
await repository.SaveAsync(employee, o => o.SkipVersionCheck());

// Immediate consistency
await repository.SaveAsync(employee, o => o.ImmediateConsistency());

// Provide original for change detection
await repository.SaveAsync(employee, o => o.AddOriginals(originalEmployee));
```

::: warning
Don't use `o.VersionCheck(false)` to skip the check. It's currently inverted: `VersionCheck(false)` keeps the check on and `VersionCheck(true)` skips it. Use `SkipVersionCheck()`. Tracked in [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344).
:::

## Deleting Documents

### Remove by ID

```csharp
await repository.RemoveAsync("employee-123");
```

`RemoveAsync(id)` and `RemoveAsync(ids)` read the documents first, because events, notifications and cache invalidation need them:

- Soft-deleted documents are removed too, unless you set a [soft delete mode](/guide/soft-deletes#removeasync-hard-delete).
- An ID that doesn't exist is ignored.
- If Elasticsearch can't read one of the documents, the call throws a `DocumentException` instead of skipping it. Time-series and parent/child repositories also throw for an ID they can't find while one of their indexes is closed or unavailable, because the document could be in that index.
- Some documents can only be found with a search: children requested without routing, and time-series documents whose ID doesn't match the date of their index. If such a document was only just added, use `ImmediateConsistency()`, or the search can miss it.

::: warning Time-series documents with a changed date
A document is deleted from the index that its current date maps to.

If you save a document with a different date, a copy stays in the old day's index, and removing by ID deletes only one of the two. (If the model is `IVersioned`, the save throws a `VersionConflictDocumentException` instead, unless you use `SkipVersionCheck()`.) To delete every copy, find the documents by ID and remove those:

```csharp
var copies = await repository.FindAsync(q => q.Id(id), o => o.IncludeSoftDeletes());
await repository.RemoveAsync(copies.Documents);
```

If you patch the date, the document stays in its old index. Removing it later looks successful but has no effect, so don't change the date with a patch.
:::

### Remove Document

```csharp
var employee = await repository.GetByIdAsync(id);
await repository.RemoveAsync(employee);
```

### Remove Multiple Documents

```csharp
var employees = await repository.GetByIdsAsync(ids);
await repository.RemoveAsync(employees);
```

### Remove All Documents

::: warning
This permanently deletes ALL documents in the index.
:::

```csharp
long deleted = await repository.RemoveAllAsync();
Console.WriteLine($"Deleted {deleted} documents");
```

### Remove with Query

For `ISearchableRepository<T>`:

```csharp
// Remove all employees in a department
long deleted = await repository.RemoveAllAsync(
    q => q.FieldEquals(e => e.Department, "Sales"));
```

::: tip Version Conflicts and Retries
When no event listeners are registered and caching is disabled, `RemoveAllAsync` uses Elasticsearch's `delete_by_query`. This API snapshots document versions when it begins and skips any document modified before the delete executes, counting it as a version conflict. Because `delete_by_query` does not support `retry_on_conflict`, the repository re-runs the query up to `Retry(n) + 1` times (default `10`, so 11 passes), with no delay between passes, until no conflicts remain.

The returned count is the cumulative number of documents deleted across all attempts. If conflicts persist after the retry budget is exhausted, a warning is logged and the partial count is returned; no exception is thrown. Check the logs, or re-query, if you need to know that everything matching was deleted. Tracked in [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344).
:::

### Soft Delete vs Hard Delete

If your entity implements `ISupportSoftDeletes`:

```csharp
// Soft delete - sets IsDeleted = true
employee.IsDeleted = true;
await repository.SaveAsync(employee);

// Hard delete - permanently removes
await repository.RemoveAsync(employee);
```

See [Soft Deletes](/guide/soft-deletes) for more details.

## Patch Operations

Patch operations allow partial updates without fetching the full document.

### Partial Patch

Update specific fields:

```csharp
await repository.PatchAsync(id, new PartialPatch(new { Age = 32 }));
```

### Script Patch

Use Elasticsearch Painless scripts:

```csharp
await repository.PatchAsync(id, new ScriptPatch("ctx._source.counter += params.increment")
{
    Params = new Dictionary<string, object> { ["increment"] = 1 }
});
```

### JSON Patch

RFC 6902 JSON Patch operations:

```csharp
var patch = new PatchDocument(
    new ReplaceOperation { Path = "name", Value = "John Smith" },
    new AddOperation { Path = "tags/-", Value = "senior" }
);
await repository.PatchAsync(id, new JsonPatch(patch));
```

### Action Patch

Lambda-based patching:

```csharp
await repository.PatchAsync(id, new ActionPatch<Employee>(e => 
{
    e.Name = "John Smith";
    e.Age = 32;
}));
```

### Bulk Patch

Patch multiple documents by query:

```csharp
// Increment counter for all employees in department
await repository.PatchAllAsync(
    q => q.FieldEquals(e => e.Department, "Engineering"),
    new ScriptPatch("ctx._source.reviewCount++"));
```

See [Patch Operations](/guide/patch-operations) for more details.

## Batch Processing

Process large datasets in batches:

```csharp
long processed = await repository.BatchProcessAsync(
    q => q.FieldEquals(e => e.Status, "pending"),
    async batch =>
    {
        foreach (var employee in batch.Documents)
        {
            // Process each employee
            await ProcessEmployeeAsync(employee);
        }
        return true; // Continue processing
    },
    o => o.PageLimit(100));

Console.WriteLine($"Processed {processed} employees");
```

Return `false` from the callback to stop processing early:

```csharp
int count = 0;
await repository.BatchProcessAsync(query, async batch =>
{
    count += batch.Documents.Count;
    return count < 1000; // Stop after 1000 documents
});
```

## Find Results

Query operations return `FindResults<T>`:

```csharp
public class FindResults<T>
{
    public IReadOnlyCollection<T> Documents { get; }
    public IReadOnlyCollection<FindHit<T>> Hits { get; }
    public long Total { get; }
    public int Page { get; }
    public bool HasMore { get; }
    
    // Automatic pagination
    public Task<bool> NextPageAsync();
}
```

### Iterating Results

```csharp
var results = await repository.FindAsync(query);

// Access documents directly
foreach (var employee in results.Documents)
{
    Console.WriteLine(employee.Name);
}

// Access hits for scores and metadata
foreach (var hit in results.Hits)
{
    Console.WriteLine($"{hit.Document.Name} (score: {hit.Score})");
}
```

### Automatic Pagination

```csharp
var results = await repository.FindAsync(query, o => o.PageLimit(100));

do
{
    foreach (var employee in results.Documents)
    {
        await ProcessAsync(employee);
    }
} while (await results.NextPageAsync());
```

## Command Options Reference

| Option | Description |
|--------|-------------|
| `.ImmediateConsistency()` | Wait for index refresh |
| `.Consistency(mode)` | Set consistency mode |
| `.Cache()` | Enable caching |
| `.CacheKey(key)` | Set cache key |
| `.CacheExpiresIn(duration)` | Set cache expiration |
| `.ReadCache(bool)` | Enable or disable cache reads without changing cache writes |
| `.ThrowOnMultiGetErrors()` | Throw when `GetByIdsAsync` can't read a document |
| `.Notifications(bool)` | Enable/disable notifications |
| `.SkipValidation()` | Skip document validation |
| `.SkipVersionCheck()` | Skip optimistic concurrency |
| `.PageLimit(limit)` | Set page size |
| `.PageNumber(page)` | Set page number |
| `.Include(field)` | Include specific field |
| `.Exclude(field)` | Exclude specific field |
| `.IncludeSoftDeletes()` | Include soft-deleted documents |
| `.SoftDeleteMode(mode)` | Set soft delete query mode |

## Error Handling

### Common Exceptions

```csharp
try
{
    await repository.SaveAsync(employee);
}
catch (DocumentNotFoundException ex)
{
    // Document doesn't exist
    Console.WriteLine($"Document {ex.Id} not found");
}
catch (VersionConflictDocumentException ex)
{
    // Optimistic concurrency conflict
    Console.WriteLine($"Version conflict: {ex.Message}");
}
catch (DocumentValidationException ex)
{
    // Validation failed
    Console.WriteLine($"Validation error: {ex.Message}");
}
catch (DuplicateDocumentException ex)
{
    // Duplicate document
    Console.WriteLine($"Duplicate document: {ex.Message}");
}
```

### Retry Pattern

A version conflict means someone else changed the document. Re-read it (bypassing the cache, which may hold the old version), re-apply your change, and save again:

```csharp
for (int attempt = 1; ; attempt++)
{
    var employee = await repository.GetByIdAsync(id, o => o.Cache(false));
    employee.Counter++;

    try
    {
        await repository.SaveAsync(employee);
        break;
    }
    catch (VersionConflictDocumentException) when (attempt < 3)
    {
    }
}
```

For simple changes like counters, a `ScriptPatch` avoids the round trip entirely.

## Partial Failure Behavior

When adding or saving multiple documents in a single call, some documents may succeed while others fail. The repository processes successes before throwing an exception for failures.

### How It Works

1. **Successful documents are fully processed** — events are fired, cache is populated, and change notifications are sent.
2. **Failed documents leave cache unchanged** — failed writes don't mutate Elasticsearch, so existing cache entries remain valid. Cache consistency for concurrent writes is handled by message bus notifications.
3. **A typed exception is thrown** after all successes are processed.

### Exception Types by Operation

| Operation | Failure Cause | Exception |
|-----------|---------------|-----------|
| `AddAsync` | Document ID already exists | `DuplicateDocumentException` |
| `SaveAsync` | Version conflict | `VersionConflictDocumentException` |
| `PatchAsync` | Version conflict | `VersionConflictDocumentException` |
| `PatchAsync` | Document not found | `DocumentNotFoundException` |
| Any | Other Elasticsearch error | `DocumentException` |

### Example

```csharp
try
{
    await repository.AddAsync(employees);
}
catch (DuplicateDocumentException ex)
{
    // Some documents were added successfully (events fired, cached, notified).
    // Duplicate documents preserve their existing cache entries (nothing was mutated).
    // ex.Message contains details about which documents failed.
    _logger.LogWarning(ex, "Some documents already existed");
}
```

### Automatic Retry Behavior

- **Bulk `AddAsync`/`SaveAsync`** (more than one document) retry items that fail with HTTP **429** or **503** up to 3 more times with exponential backoff (1s, 2s, 4s).
- **Single-document `AddAsync`/`SaveAsync`** are **not** retried on 429/503 today. Tracked in [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344).
- **Version conflicts (409)** on `AddAsync`/`SaveAsync` are **never** retried; the caller has to re-read and re-apply.
- `o.Retry(n)` has **no effect** on `AddAsync`/`SaveAsync`.
- `DuplicateDocumentException` is **not** retried.

**Bulk delete retry**: Multi-document `RemoveAsync` (bulk delete) has its own dedicated retry loop — up to 3 retries with exponential backoff (1s, 2s, 4s) for transient 429/503 errors. Successfully deleted documents from earlier attempts are processed (events, cache, notifications) even if later retries fail for remaining documents. Fatal and conflict (HTTP 409) item IDs are accumulated across all attempts; remaining retryable errors and transport failures are surfaced through the final `BulkResult`, and any final error state (`HasErrors`) is thrown after the loop.

::: tip
For operations where version conflicts are expected (e.g., high-contention counters), use a `ScriptPatch` instead of `SaveAsync`. Script patches run on the Elasticsearch node and conflicts are retried server-side (`retry_on_conflict`, set with `o.Retry(n)`, default 10).
:::

## Next Steps

- [Querying](/guide/querying) - Build dynamic queries
- [Patch Operations](/guide/patch-operations) - Advanced patching
- [Caching](/guide/caching) - Cache configuration
- [Soft Deletes](/guide/soft-deletes) - Soft delete behavior
