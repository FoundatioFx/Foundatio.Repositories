# Troubleshooting

This guide covers common issues and solutions when working with Foundatio.Repositories.

## Connection Issues

### Cannot Connect to Elasticsearch

**Symptoms:**
- `No connection could be made`
- `Connection refused`
- Timeout errors

**Solutions:**

1. **Verify Elasticsearch is running:**

```bash
curl http://localhost:9200
```

2. **Check connection string:**

```csharp
protected override NodePool CreateConnectionPool()
{
    // Ensure URL is correct
    return new SingleNodePool(new Uri("http://localhost:9200"));
}
```

3. **Check firewall/network:**

```bash
# Test connectivity
telnet localhost 9200
```

4. **Enable debug logging:**

```csharp
protected override void ConfigureSettings(ElasticsearchClientSettings settings)
{
    settings.DisableDirectStreaming();
    settings.PrettyJson();
}
```

### Authentication Errors

**Symptoms:**
- `401 Unauthorized`
- `403 Forbidden`

**Solutions:**

```csharp
protected override void ConfigureSettings(ElasticsearchClientSettings settings)
{
    // Basic authentication
    settings.Authentication(new BasicAuthentication("username", "password"));

    // Or API key
    settings.Authentication(new ApiKey("encoded-api-key"));
}
```

## Index Issues

### Index Not Found

**Symptoms:**
- `index_not_found_exception`
- `no such index`

**Solutions:**

1. **Configure indexes on startup:**

```csharp
await configuration.ConfigureIndexesAsync();
```

2. **Check index name:**

```csharp
// Versioned indexes have version suffix
// "employees" -> "employees-v1"
var indexName = index.VersionedName;
```

3. **Verify index exists:**

```bash
curl http://localhost:9200/_cat/indices
```

### Mapping Conflicts

> See [Mapping Lifecycle](/guide/index-management#mapping-lifecycle) for a complete breakdown of how and when mappings are applied per index type, including important differences for `DailyIndex`/`MonthlyIndex`.

**Symptoms:**
- `mapper_parsing_exception`
- `failed to parse field`

**Solutions:**

1. **Increment index version:**

```csharp
// Change version to trigger reindex
public EmployeeIndex(...) : base(configuration, "employees", version: 2) { }
```

2. **Delete and recreate index (development only):**

```csharp
await configuration.DeleteIndexesAsync();
await configuration.ConfigureIndexesAsync();
```

3. **Check field types match:**

```csharp
// Ensure mapping matches data types
.IntegerNumber(e => e.Age)
```

## Query Issues

### No Results Returned

**Symptoms:**
- Empty results when data exists
- `Total: 0`

**Solutions:**

1. **Check soft delete mode:**

```csharp
// Include soft-deleted documents
var results = await repository.FindAsync(query, o => o.IncludeSoftDeletes());
```

2. **Use immediate consistency:**

```csharp
// Wait for index refresh
await repository.AddAsync(entity, o => o.ImmediateConsistency());
var results = await repository.FindAsync(query);
```

3. **Verify filter syntax:**

```csharp
// Check filter expression
var results = await repository.FindAsync(q => q.FieldEquals(e => e.Status, "active"));

// Debug: Log the query
var results = await repository.FindAsync(query, o => o.QueryLogLevel(LogLevel.Debug));
```

4. **Check field names:**

```csharp
// Use exact field names from mapping
// "name" vs "name.keyword" for exact match
```

### Query Syntax Errors

**Symptoms:**
- `query_parsing_exception`
- `failed to parse query`

**Solutions:**

1. **Escape special characters:**

```csharp
// Escape: + - = && || > < ! ( ) { } [ ] ^ " ~ * ? : \ /
var escaped = Regex.Escape(userInput);
```

2. **Use strongly-typed queries:**

```csharp
// Instead of filter expression
var results = await repository.FindAsync(q => q
    .FieldEquals(e => e.Status, "active")
    .FieldCondition(e => e.Name, ComparisonOperator.Contains, "John"));
```

For numeric comparisons, use `FilterExpression` with Lucene syntax:

```csharp
var results = await repository.FindAsync(q => q
    .FieldEquals(e => e.Status, "active")
    .FilterExpression("age:[25 TO *]"));
```

## Cache Issues

### Stale Data

**Symptoms:**
- Old data returned after updates
- Changes not reflected

**Solutions:**

1. **Manually invalidate cache:**

```csharp
await repository.InvalidateCacheAsync(document);
await repository.InvalidateCacheAsync("custom-cache-key");
```

2. **Disable cache for debugging:**

```csharp
var results = await repository.FindAsync(query, o => o.Cache(false));
```

3. **Check cache invalidation gaps:**

```csharp
// PatchAllAsync doesn't invalidate custom keys
await repository.PatchAllAsync(query, patch);
await repository.InvalidateCacheAsync("affected-key");
```

### Cache Key Conflicts

**Symptoms:**
- Wrong data returned
- Data from different queries mixed

**Solutions:**

```csharp
// Use unique, consistent cache keys
var key = $"employee:email:{email.ToLowerInvariant()}";
var results = await repository.FindOneAsync(query, o => o.Cache(key));
```

## Version Conflicts

### VersionConflictDocumentException

**Symptoms:**
- `version_conflict_engine_exception`
- `VersionConflictDocumentException`

**Solutions:**

1. **Re-read, re-apply, and retry** (bypass the cache so you don't re-read the stale copy):

```csharp
for (int attempt = 1; ; attempt++)
{
    var doc = await repository.GetByIdAsync(id, o => o.Cache(false));
    doc.Name = "Updated";

    try
    {
        await repository.SaveAsync(doc);
        break;
    }
    catch (VersionConflictDocumentException) when (attempt < 3)
    {
    }
}
```

2. **Skip version check (only if overwriting concurrent changes is acceptable):**

```csharp
await repository.SaveAsync(document, o => o.SkipVersionCheck());
```

Don't use `VersionCheck(false)` for this; it's inverted today ([#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344)).

3. **Use server-side operations:**

```csharp
// Applied to the latest document on the node; conflicts are retried there
await repository.PatchAsync(id, new ScriptPatch("ctx._source.counter++"));
```

4. **Make sure `Version` came from a read.** A `Version` you set yourself, one read from `_source` (raw queries, `top_hits` aggregations), or one captured before a reindex can be stale. See [Versioning](/guide/versioning#where-the-version-comes-from-on-reads).

## Performance Issues

### Slow Queries

**Symptoms:**
- High query latency
- Timeouts

**Solutions:**

1. **Add appropriate indexes:**

```csharp
// Ensure fields are properly mapped
.Keyword(f => f.Name(e => e.Status))  // For filtering
.Text(f => f.Name(e => e.Name).AddKeywordAndSortFields())  // For search + sort
```

2. **Limit result size:**

```csharp
var results = await repository.FindAsync(query, o => o.PageLimit(100));
```

3. **Use field selection:**

```csharp
var results = await repository.FindAsync(query, o => o
    .Include(e => e.Id)
    .Include(e => e.Name));
```

4. **Use search-after for deep pagination:**

```csharp
var results = await repository.FindAsync(query, o => o.SearchAfterPaging());
```

### Memory Issues

**Symptoms:**
- `OutOfMemoryException`
- High memory usage

**Solutions:**

1. **Use batch processing:**

```csharp
await repository.BatchProcessAsync(query, async batch =>
{
    // Process in batches
    return true;
}, o => o.PageLimit(500));
```

2. **Use snapshot paging for large exports:**

```csharp
var results = await repository.FindAsync(query, o => o.SnapshotPaging());
```

### Reindex Rejected Due to Indexing Pressure

**Symptoms:**

- A reindex fails (or the reindex task status can no longer be retrieved) with a server error like:

```text
Server Error (Index=): rejected execution of coordinating operation
[coordinating_and_primary_bytes=0, replica_bytes=0, all_bytes=0,
coordinating_operation_bytes=158478331, max_coordinating_bytes=107374182]
```

- The error `type` is `es_rejected_execution_exception` with an HTTP `429` status.
- Repeated `Error getting task status while reindexing: "{OldIndex}" -> "{NewIndex}"` log entries, possibly followed by a `ReindexIncompleteException` saying that `the status of task ... could not be read {N} times in a row`.

**Cause:**

Elasticsearch reserves a portion of JVM heap for in-flight indexing work — the [`indexing_pressure.memory.limit`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/indexing-pressure-settings) node setting, which defaults to **10% of heap**. Every indexing request (including the internal bulk writes issued by the `_reindex` API) is accounted against this budget for the full duration of its coordinating/primary/replica stages. If a single bulk sub-request's estimated size exceeds the remaining budget, Elasticsearch immediately rejects it rather than queuing it — this is a deliberate back-pressure mechanism, not a bug. It's more likely to trigger during reindexing because reindex batches (default 1000 documents) scale with document size: large documents can produce a bulk payload well over 100MB on a modestly sized node. See [Rejected requests: Analyze indexing pressure](https://www.elastic.co/docs/troubleshoot/elasticsearch/rejected-requests#analyze-indexing-pressure) for the full explanation.

**Solutions:**

1. **Reduce the reindex batch size** so each internal bulk sub-request stays well under the indexing pressure limit:

```csharp
public EmployeeIndex(IElasticConfiguration configuration)
    : base(configuration, "employees", version: 2)
{
    ReindexBatchSize = 200; // default: 1000
}
```

2. **Throttle the reindex** to reduce sustained load on a cluster that's also serving other traffic:

```csharp
ReindexRequestsPerSecond = 500; // default: unlimited
```

3. **Check node heap and `indexing_pressure.memory.limit`** via the [node stats API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-nodes-stats) if rejections continue after lowering the batch size — the node may simply be undersized for the document volume/size involved.

If Elasticsearch rejected documents because of load, the message of the `ReindexIncompleteException` names both settings. Running the reindex again without changing them rarely helps, because Elasticsearch already repeats rejected documents for about a minute. A full disk (flood-stage watermark) is also reported as `429`. In that case, free up disk space instead.

See [Throttling Reindex Load](./index-management.md#throttling-reindex-load) for more on both properties. Reindex task-status polling also backs off automatically (starting at 1 second, doubling up to a 30 second cap, with +/-25% jitter) after this library's fix for this exact scenario, so transient rejections while polling no longer retry in a tight loop or in lockstep with other reindex operations hitting the same cluster-wide condition.

If a copy fails only because of load, the library waits about 5, 10 and then 20 seconds and copies again, up to 3 times. This helps if the load passes soon, but not if the batches are too large for the node. A copy fails only because of load when the whole task was rejected (`es_rejected_execution_exception` or `circuit_breaking_exception`) or when every failed document has the status `429` or `503`. Each attempt starts from the beginning, so the reported progress goes back, and logs a warning that starts with `Elasticsearch throttled the reindex`. If the last attempt fails too, only its failures are added to the error index. Any other failure, such as a mapping error, fails the reindex at once.

Only the first pass and the catch-up while the old index still accepts writes are repeated. During the [last pass](./index-management.md#catch-up-strategy) the old index refuses writes, and repeating it would make that last longer. If Elasticsearch rejects it, the reindex fails, the old index accepts writes again and the alias stays on it, so you can run the reindex again when there is less load. A `ReindexWorkItem` with a `StartUtc` whose alias had already moved isn't repeated either, because copying again could overwrite newer documents in the new index. The request that starts a pass is different: if it never reaches Elasticsearch, or Elasticsearch refuses it with `429` or `503`, nothing was copied, so it is sent again in every pass. See [Error Handling During Reindex](./index-management.md#error-handling-during-reindex) for what to do when a reindex fails.

If you configure a low `ReindexRequestsPerSecond` to work around this, note that the reindex's stall-detection timeout (10 minutes by default) automatically extends to accommodate the resulting longer pause between batches, so throttling to avoid indexing pressure rejections won't itself cause the reindex to be cancelled as falsely "stalled."

## Notification Issues

### EntityChanged Not Received

**Symptoms:**
- Subscribers not receiving notifications
- Message bus appears silent

**Solutions:**

1. **Verify message bus is configured:**

```csharp
public MyElasticConfiguration(IMessageBus messageBus, ...)
    : base(messageBus: messageBus, ...) { }
```

2. **Check notifications are enabled:**

```csharp
// Repository level
NotificationsEnabled = true;

// Operation level
await repository.SaveAsync(entity, o => o.Notifications(true));
```

3. **Verify subscription:**

```csharp
await messageBus.SubscribeAsync<EntityChanged>(async (msg, ct) =>
{
    Console.WriteLine($"Received: {msg.Type} {msg.ChangeType}");
});
```

### Soft Delete Not Sending Removed

**Symptoms:**
- Soft delete sends `ChangeType.Saved` instead of `Removed`

**Solutions:**

```csharp
// Enable originals tracking
public class EmployeeRepository : ElasticRepositoryBase<Employee>
{
    public EmployeeRepository(EmployeeIndex index) : base(index)
    {
        OriginalsEnabled = true;  // Required for soft delete detection
    }
}
```

## Debugging Tips

### Enable Detailed Logging

```csharp
// In configuration
protected override void ConfigureSettings(ElasticsearchClientSettings settings)
{
    settings.DisableDirectStreaming();
    settings.PrettyJson();
}

// Per query
var results = await repository.FindAsync(query, o => o.QueryLogLevel(LogLevel.Debug));
```

### Inspect Elasticsearch Directly

```bash
# Check cluster health
curl http://localhost:9200/_cluster/health

# List indexes
curl http://localhost:9200/_cat/indices

# View mapping
curl http://localhost:9200/employees/_mapping

# Search directly
curl -X POST http://localhost:9200/employees/_search -H 'Content-Type: application/json' -d '
{
  "query": { "match_all": {} }
}'
```

### Check Index Statistics

```bash
curl http://localhost:9200/employees/_stats
```

## Common Error Messages

| Error | Cause | Solution |
|-------|-------|----------|
| `index_not_found_exception` | Index doesn't exist | Run `ConfigureIndexesAsync()` |
| `mapper_parsing_exception` | Type mismatch | Check field types in mapping |
| `version_conflict_engine_exception` | Concurrent modification | Implement retry or skip version check |
| `search_phase_execution_exception` | Query error | Check query syntax |
| `circuit_breaking_exception` | Memory limit | Reduce batch size |
| `cluster_block_exception` | Cluster read-only | Check disk space |
| `cluster_block_exception` with `index write (api)` | A reindex is switching to the new index or was interrupted while it did, or the write goes to an old index that was kept | Repeat the write. If it keeps failing and no reindex is running, reindex again. If you went back to the old version of the app instead, allow writes with `PUT {index}/_settings` and `{ "index.blocks.write": false }`. See [Catch-Up Strategy](./index-management.md#catch-up-strategy) and [Going Back to the Old Version](./index-management.md#going-back-to-the-old-version) |
| `ReindexIncompleteException` | A reindex couldn't confirm that every document was copied | See [Error Handling During Reindex](./index-management.md#error-handling-during-reindex) |
| `es_rejected_execution_exception` ("rejected execution of coordinating operation") | Indexing pressure limit exceeded, often during reindex of large documents | Lower `ReindexBatchSize`/`ReindexRequestsPerSecond`, see [Reindex Rejected Due to Indexing Pressure](#reindex-rejected-due-to-indexing-pressure) |

## Repository Exception Types

Foundatio.Repositories uses typed exceptions so callers can handle specific failure modes. The exceptions listed below inherit from `DocumentException`.

| Exception | When Thrown | Retryable? |
|-----------|------------|------------|
| `DuplicateDocumentException` | `AddAsync` when a document with the same ID already exists | No — remove the existing document or use `SaveAsync` |
| `VersionConflictDocumentException` | `SaveAsync` / `PatchAsync` when the document version doesn't match (HTTP 409) | Yes — re-fetch the document and retry |
| `DocumentNotFoundException` | `PatchAsync` when the target document doesn't exist (HTTP 404) | No — verify the document ID |
| `DocumentValidationException` | Any write operation when document validation fails | No — fix the document data |
| `DocumentException` | Other Elasticsearch errors not covered above | Depends on the underlying cause |

### Partial Failures on Bulk Operations

When `AddAsync` or `SaveAsync` is called with multiple documents, some may succeed and others may fail. The repository:

1. **Processes all successes first** — fires events, populates cache, sends notifications.
2. **Leaves failed documents' cache unchanged** — failed writes don't mutate Elasticsearch, so existing cache entries remain valid. The writer that caused a conflict handles its own cache update via message bus notifications.
3. **Throws a typed exception** — `DuplicateDocumentException` for add, `VersionConflictDocumentException` for save.

```csharp
try
{
    await repository.AddAsync(documents);
}
catch (DuplicateDocumentException ex)
{
    // Successful documents were fully processed.
    // Duplicate documents: existing cache entries preserved (nothing was mutated).
    _logger.LogWarning(ex, "Partial failure: some documents already existed");
}
catch (VersionConflictDocumentException ex)
{
    _logger.LogWarning(ex, "Partial failure: some documents had version conflicts");
}
```

### Transient Error Retries

Bulk writes (`AddAsync`/`SaveAsync` with more than one document, bulk `RemoveAsync`) retry failed items:

- **HTTP 429** (Too Many Requests) — retried with exponential backoff, up to 3 retries (4 total attempts)
- **HTTP 503** (Service Unavailable) — retried with exponential backoff, up to 3 retries (4 total attempts)
- **HTTP 409** (Version Conflict) — **not** retried; the caller must handle conflict resolution
- `DuplicateDocumentException` — **not** retried

Single-document `AddAsync`/`SaveAsync` aren't retried on 429/503 today. Patches go through the repository resilience policy, which also retries version conflicts on the fetch-and-index paths. See [Versioning: Retry options](/guide/versioning#retry-options) and [#344](https://github.com/FoundatioFx/Foundatio.Repositories/issues/344).

::: info Reindex task-status polling uses its own backoff
This resilience policy covers starting each reindex pass, the alias update and the document counts. The request that starts a pass is only sent again if it never reached Elasticsearch, or if Elasticsearch refused it with 429 or 503. Once reindexing has started, progress is monitored by repeatedly polling the Elasticsearch task status API, which is a plain "did this succeed" response rather than a thrown exception — so it isn't covered by the policy above. That polling loop has its own dedicated exponential backoff (1 second, doubling up to a 30 second cap, with +/-25% jitter so concurrent reindex operations failing for the same reason don't retry in lockstep) on failure. See [Reindex Rejected Due to Indexing Pressure](#reindex-rejected-due-to-indexing-pressure) for the scenario this protects against.
:::

## Aggregation Warnings

### doc_count_error_upper_bound Warning

**Symptoms:**
- Warning-level log message about `doc_count_error_upper_bound` in terms aggregation results

**Explanation:**

When running terms aggregations across multiple shards, Elasticsearch returns an approximate count. The `doc_count_error_upper_bound` field indicates the maximum potential error in document counts for each term bucket. A non-zero value means shard-level approximations may have affected the results.

**Solutions:**

1. **Increase `shard_size`** if accuracy matters for your use case — this makes Elasticsearch consider more terms per shard before combining results
2. **Use a single shard** for small indexes where exact counts are important
3. **Ignore the warning** if approximate counts are acceptable for your use case (this is common for analytics and dashboards)

## Getting Help

1. **Check logs** - Enable debug logging
2. **Inspect Elasticsearch** - Use Kibana or curl
3. **Review documentation** - Check specific feature guides
4. **GitHub Issues** - Search existing issues or create new one
5. **Discord** - Join the Foundatio Discord community

## Next Steps

- [Configuration](/guide/configuration) - Configuration options
- [Elasticsearch Setup](/guide/elasticsearch-setup) - Connection setup
- [Caching](/guide/caching) - Cache troubleshooting
