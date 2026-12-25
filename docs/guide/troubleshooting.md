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
- Repeated `Error getting task status while reindexing: "{OldIndex}" -> "{NewIndex}"` log entries, possibly followed by `Failed to get the status {N} times in a row for reindex task ...`.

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

See [Throttling Reindex Load](./index-management.md#throttling-reindex-load) for more on both properties. Reindex task-status polling also backs off automatically (starting at 1 second, doubling up to a 30 second cap, with +/-25% jitter) after this library's fix for this exact scenario, so transient rejections while polling no longer retry in a tight loop or in lockstep with other reindex operations hitting the same cluster-wide condition.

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
| `cluster_block_exception` | Cluster read-only, or the index is blocked for writes | Check disk space and the `index.blocks` settings |
| `es_rejected_execution_exception` ("rejected execution of coordinating operation") | Indexing pressure limit exceeded, often during reindex of large documents | Lower `ReindexBatchSize`/`ReindexRequestsPerSecond`, see [Reindex Rejected Due to Indexing Pressure](#reindex-rejected-due-to-indexing-pressure) |

## Repository Exception Types

Foundatio.Repositories uses typed exceptions so callers can handle specific failure modes. The exceptions listed below inherit from `DocumentException`.

| Exception | When Thrown | Retryable? |
|-----------|------------|------------|
| `DuplicateDocumentException` | `AddAsync` when a document with the same ID already exists, and no document in the call failed for another reason | No — remove the existing document or use `SaveAsync` |
| `VersionConflictDocumentException` | `SaveAsync` / `RemoveAsync(document)` / `PatchAsync` / `PatchAllAsync` when the document version doesn't match (HTTP 409) | Yes — re-fetch the document and retry |
| `DocumentNotFoundException` | `PatchAsync` when a target document doesn't exist (HTTP 404). With several IDs, the others are patched first | No — verify the document ID |
| `DocumentValidationException` | Any write operation when document validation fails | No — fix the document data |
| `DocumentVersioningNotSupportedException` | `SaveAsync` / `RemoveAsync(document)` with a document from an add, save or search on an index with sequence numbers disabled, or `PatchAsync` / `PatchAllAsync` there with a `JsonPatch`, `ActionPatch` or pipeline `PartialPatch` | No — see [Indexes Without Sequence Numbers](/guide/versioning#indexes-without-sequence-numbers-elasticsearch-9-4) |
| `DocumentException` | Other Elasticsearch errors not covered above | Depends on the underlying cause |

### Partial Failures on Bulk Operations

When `AddAsync`, `SaveAsync` or `RemoveAsync` is called with multiple documents, some may succeed and others may fail. The repository:

1. **Removes conflicting and failed documents from the cache** — the stored document may differ from the cached one, because someone else wrote it or because a write that timed out was applied anyway. Documents rejected because of load or a write block were never written, so their entries stay.
2. **Processes all successes** — fires events, populates cache, sends notifications.
3. **Throws a typed exception** — `DuplicateDocumentException` for an add where every failure is a duplicate, `VersionConflictDocumentException` for a save or remove with a conflict, otherwise usually `DocumentException`. The message counts the failures of each kind.

```csharp
try
{
    await repository.AddAsync(documents);
}
catch (DuplicateDocumentException ex)
{
    // Every document that isn't a duplicate was fully processed.
    _logger.LogWarning(ex, "Partial failure: some documents already existed");
}
catch (VersionConflictDocumentException ex)
{
    _logger.LogWarning(ex, "Partial failure: some documents had version conflicts");
}
```

### Transient Error Retries

`AddAsync`, `SaveAsync` and `RemoveAsync` retry documents that Elasticsearch rejected, up to `o.Retry(n)` times (default 10):

- **HTTP 429** (Too Many Requests) — retried with exponential backoff
- **HTTP 503** (Service Unavailable) — retried with exponential backoff if Elasticsearch reported it. The repository doesn't retry a 503 from a gateway or proxy, because the write may have been applied. See [Gateway errors and lost responses on writes](#gateway-errors-and-lost-responses-on-writes)
- **HTTP 403** (Forbidden) — retried with exponential backoff only if the index is blocked for writes (`index.blocks.write`) and the write doesn't check a version. Missing permissions and other blocks are **not** retried
- **HTTP 409** (Version Conflict) — **not** retried; the caller must handle conflict resolution
- `DuplicateDocumentException` — **not** retried

The first retry is always sent, the others only start within 30 seconds of the first request, so a write can fail with retries left when the requests themselves are slow. Each retry logs a warning with the number of failed documents, the attempt and Elasticsearch's reason. Patches by ID are retried in the same cases and also retry version conflicts. See [Versioning: Retry options](/guide/versioning#retry-options).

::: info Reindex task-status polling uses its own backoff
This resilience policy covers the initial reindex kickoff request. Once reindexing has started, progress is monitored by repeatedly polling the Elasticsearch task status API, which is a plain "did this succeed" response rather than a thrown exception — so it isn't covered by the policy above. That polling loop has its own dedicated exponential backoff (1 second, doubling up to a 30 second cap, with +/-25% jitter so concurrent reindex operations failing for the same reason don't retry in lockstep) on failure. See [Reindex Rejected Due to Indexing Pressure](#reindex-rejected-due-to-indexing-pressure) for the scenario this protects against.
:::

### Gateway Errors and Lost Responses on Writes

When a gateway or proxy answers a write with 502, 503 or 504, or the connection drops before the response arrives, Elasticsearch may already have applied the write. The Elasticsearch client normally sends such a request again to the next node. Repositories turn that off for writes, because it can run a script twice, or report a save that worked as a version conflict. The write is sent once and the call throws a `DocumentException`. It also throws one when the connection drops in the middle of the response.

- Read the document again before you repeat the write.
- Reads still move on to the next node. So does a write when the client couldn't connect, because nothing was sent. A connect timeout that you set on your own HTTP handler doesn't count as that, because .NET reports it like any other timeout.
- Removing a single document still moves on too, because a repeated delete does no harm.
- A 503 that Elasticsearch itself reports, for example from a node that hasn't joined its cluster yet, isn't sent to the next node either. Adds, saves, removes and patches by ID are [retried by the repository](#transient-error-retries) instead. Update and delete by query throw.
- Requests you send yourself through `configuration.Client` and reindexing keep the client's behavior.
- If `CreateElasticClient` returns a subclass of `ElasticsearchClient`, repositories can't turn it off, and a patch can be applied twice. The repository logs a warning.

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
