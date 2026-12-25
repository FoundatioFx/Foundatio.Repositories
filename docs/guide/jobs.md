# Jobs

Foundatio.Repositories provides built-in jobs for index maintenance, snapshots, and cleanup. This guide covers the available jobs and how to use them.

## Overview

Jobs are background tasks that perform maintenance operations on your Elasticsearch indexes. They're built on Foundatio's job infrastructure.

## Available Jobs

| Job | What it does | Constructor |
|-----|--------------|-------------|
| `MaintainIndexesJob` | Updates the aliases of every configured index and deletes expired indexes if `DiscardExpiredIndexes` is true | `(configuration, lockProvider, loggerFactory)` |
| `SnapshotJob` | Creates a snapshot in the snapshot repository `data` and waits up to one hour for it to finish | `(client, lockProvider, timeProvider, loggerFactory)` |
| `CleanupSnapshotJob` | Deletes snapshots older than 3 days from the snapshot repository `data` | `(client, loggerFactory)` |
| `CleanupIndexesJob` | Deletes indexes named `{prefix}-yyyy.MM.dd` by age, by default `logstash` and `.marvel` indexes older than 7 days | `(client, lockProvider, timeProvider, loggerFactory)` |

Run them on a schedule with `AddCronJob` from the `Foundatio.Extensions.Hosting` package:

```csharp
// The jobs get these from dependency injection
services.AddSingleton<IElasticConfiguration>(sp => sp.GetRequiredService<MyElasticConfiguration>());
services.AddSingleton<ElasticsearchClient>(sp => sp.GetRequiredService<IElasticConfiguration>().Client);
services.AddSingleton<ILockProvider>(sp => sp.GetRequiredService<IElasticConfiguration>().LockProvider);
services.AddSingleton(TimeProvider.System);

services.AddCronJob<MaintainIndexesJob>("0 * * * *");  // Every hour
```

::: warning Don't use `AddJob` without an interval
`services.AddJob<MaintainIndexesJob>()` starts the job again as soon as it finishes, so it calls Elasticsearch in an endless loop. The same is true for the other jobs in the table.
:::

### Snapshots

Register the snapshot repository in Elasticsearch first. The location must be listed in `path.repo` in `elasticsearch.yml`:

```json
PUT _snapshot/backups
{
  "type": "fs",
  "settings": { "location": "/mnt/backups" }
}
```

Derive from `SnapshotJob` to use another repository name or to include only some indexes:

```csharp
using Elastic.Clients.Elasticsearch.Snapshot;

public class BackupJob : SnapshotJob
{
    public BackupJob(ElasticsearchClient client, ILockProvider lockProvider, TimeProvider timeProvider, ILoggerFactory loggerFactory)
        : base(client, lockProvider, timeProvider, loggerFactory)
    {
        Repository = "backups";
        IncludedIndexes.Add("employees*");
    }

    public override async Task OnFailure(string snapshotName, CreateSnapshotResponse response, TimeSpan duration)
    {
        await base.OnFailure(snapshotName, response, duration);
        // Alert someone: the job itself still returns Success
    }
}
```

`SnapshotJob` returns `JobResult.Success` even if the snapshot failed or didn't finish in time, so override `OnFailure` to find out. If the snapshot repository doesn't exist, the job returns a cancelled result.

`CleanupSnapshotJob` needs the same repository name and the age you want to keep:

```csharp
var job = new CleanupSnapshotJob(client, loggerFactory);
job.AddRepository("backups", TimeSpan.FromDays(30));
await job.RunAsync();
```

### Deleting Old Indexes

Use `CleanupIndexesJob` for dated indexes that no index class manages. For a `DailyIndex` or `MonthlyIndex`, set [`MaxIndexAge` and `DiscardExpiredIndexes`](/guide/index-management#configuring-retention) instead.

```csharp
public class CleanupLogsJob : CleanupIndexesJob
{
    public CleanupLogsJob(ElasticsearchClient client, ILockProvider lockProvider, TimeProvider timeProvider, ILoggerFactory loggerFactory)
        : base(client, lockProvider, timeProvider, loggerFactory)
    {
        AddIndex("app-logs", TimeSpan.FromDays(30));  // Deletes app-logs-2024.01.15 after 30 days
    }
}
```

### ElasticMigrationJob

`ElasticMigrationJobBase` is an **abstract, opt-in** base class for a job that runs pending data migrations and then reindexes every outdated versioned index:

```csharp
public abstract class ElasticMigrationJobBase : JobBase
{
    protected override async Task<JobResult> RunInternalAsync(JobContext context)
    {
        // Create/update indexes and mappings without enqueuing the (no-op for
        // time-series) queue-based reindex path:
        await _configuration.ConfigureIndexesAsync(null, false);

        await _migrationManager.Value.RunMigrationsAsync();

        // Reindexes every outdated IVersionedIndex directly (index.ReindexAsync()),
        // one index at a time internally, but all outdated indexes IN PARALLEL
        // (Task.WhenAll) relative to each other.
        var tasks = _configuration.Indexes.OfType<IVersionedIndex>().Select(ReindexIfNecessary);
        await Task.WhenAll(tasks);

        return JobResult.Success;
    }
}
```

::: warning This is scaffolding you opt into — nothing runs it for you
`ElasticMigrationJobBase` is **not** auto-registered, auto-discovered, or scheduled by the library, and nothing in this repo (including its own [sample app](https://github.com/FoundatioFx/Foundatio.Repositories/tree/main/samples/Foundatio.SampleApp)) derives from it. If you want a repeatable "run migrations + reindex everything outdated" job, derive from it yourself and register/schedule it in your own app (`services.AddJob<YourMigrationJob>()`). For a one-time version upgrade, it's simpler — and more predictable — to call `configuration.ReindexAsync()` / `index.ReindexAsync()` directly; see [What actually triggers a reindex](/guide/index-management#what-actually-triggers-a-reindex).
:::

**Usage (if you choose to derive from it):**

```csharp
public class MyMigrationJob : ElasticMigrationJobBase
{
    public MyMigrationJob(MigrationManager migrationManager, IElasticConfiguration configuration, ILoggerFactory loggerFactory)
        : base(migrationManager, configuration, loggerFactory) { }

    protected override void Configure(MigrationManager manager)
    {
        // Register your MigrationBase implementations here
    }
}

// Register and run it like any other job
services.AddJob<MyMigrationJob>();
```

### ReindexWorkItemHandler

Handles reindexing operations as background work items with automatic lock renewal and progress reporting:

```csharp
public class ReindexWorkItem
{
    public string OldIndex { get; set; }
    public string NewIndex { get; set; }
    public string Alias { get; set; }
    public string Script { get; set; }        // Painless script for data transformation
    public bool DeleteOld { get; set; }       // Delete old index after successful reindex
    public string TimestampField { get; set; } // Field for incremental reindex
    public DateTime? StartUtc { get; set; }   // Start time for incremental reindex
    public int? ReindexBatchSize { get; set; }          // Documents per internal bulk batch (default: 1000)
    public float? ReindexRequestsPerSecond { get; set; } // Throttle in docs/sec (default: unlimited)
}
```

**Features:**
- **Automatic Lock Renewal**: The handler sets `AutoRenewLockOnProgress = true`, which automatically renews the distributed lock whenever progress is reported
- **Progress Reporting**: Reports progress percentage and status messages during reindex
- **Two-Pass Reindex**: Performs a second pass to catch documents modified during the first pass. Uses `TimestampField` if available; falls back to ObjectId-based range queries if document IDs are ObjectId-format; logs a warning if neither strategy is available
- **Error Handling**: Failed documents are stored in an error index (`{newIndex}-error`)
- **Resilient Status Polling**: Progress is tracked by repeatedly polling the Elasticsearch task status API; failures back off exponentially with jitter (1 second, doubling up to a 30 second cap, +/-25% jitter) instead of retrying immediately, so a struggling cluster isn't hammered with repeated requests, and multiple work items failing at once don't retry in lockstep
- **Stall Detection Scales With Throttle**: A reindex making no progress for too long is treated as stalled and abandoned. The threshold defaults to 10 minutes, but when `ReindexRequestsPerSecond` is set low enough that Elasticsearch's own inter-batch pause (`ReindexBatchSize` ÷ `ReindexRequestsPerSecond`, with a 3x safety margin) would exceed 10 minutes, the threshold extends to cover it - so a healthy, intentionally throttled reindex isn't mistaken for a stalled one
- **Validated Throttle Settings**: `ReindexBatchSize`/`ReindexRequestsPerSecond` must be positive, finite numbers when set - `ReindexAsync` throws `ArgumentOutOfRangeException` immediately for a zero, negative, `NaN`, or infinite value

::: warning Enqueuing a work item is not enough on its own
For this to run, something has to actually dequeue `ReindexWorkItem`s and dispatch them to `ReindexWorkItemHandler` — you need your own queue worker with the handler registered (e.g. via a `JobManager`/`WorkItemHandlers` setup). Simply calling `queue.EnqueueAsync(...)` below, with nothing processing the queue, leaves the work item sitting there indefinitely. Also, **this path does not work for `DailyIndex`/`MonthlyIndex`** — the old/new index names must be exact, existing index (or alias) names, so a dated partition's real name (`audit-v1-2024.01`) has to be used, not the unversioned base name. See [What actually triggers a reindex](/guide/index-management#what-actually-triggers-a-reindex) for the recommended direct alternative for time-series indexes.
:::

**Usage:**

```csharp
// Queue a reindex work item
await queue.EnqueueAsync(new ReindexWorkItem
{
    OldIndex = "employees-v1",
    NewIndex = "employees-v2",
    Alias = "employees",
    Script = "ctx._source.department = ctx._source.dept; ctx._source.remove('dept');",
    DeleteOld = true,
    TimestampField = "updatedUtc",  // Enable two-pass reindex
    ReindexBatchSize = 200,          // Lower this if large documents trip indexing pressure limits
    ReindexRequestsPerSecond = 500   // Optional: throttle to reduce load on a busy cluster
});
```

See [Throttling Reindex Load](/guide/index-management#throttling-reindex-load) and [Reindex Rejected Due to Indexing Pressure](/guide/troubleshooting#reindex-rejected-due-to-indexing-pressure) for why you'd set these.

## Reindex Progress Monitoring

The `ElasticReindexer` provides detailed progress reporting during reindex operations:

### Progress Callback

```csharp
await configuration.ReindexAsync(progressCallbackAsync: async (progress, message) =>
{
    // progress: 0-100 with one outdated index, 0-50 for each of two, and so on
    // message: Status description

    _logger.LogInformation("Reindex {Progress}%: {Message}", progress, message);

    // Update metrics or UI
    await UpdateProgressMetricAsync(progress);
});
```

### Progress Stages

The reindex process reports progress through several stages:

| Progress | Stage |
|----------|-------|
| 0% | Starting reindex |
| 0-90% | First pass: copying documents |
| 91% | First pass complete, updating aliases |
| 92% | Aliases updated |
| 92-96% | Second pass: catching modified documents |
| 97% | Second pass complete |
| 98% | Verifying document counts |
| 99% | Deleting old index (if configured) |
| 100% | Complete |

### Progress Messages

Example progress messages during reindex:

```
0%: Starting reindex...
45%: Total: 1,000,000 Completed: 450,000 VersionConflicts: 0
90%: Total: 1,000,000 Completed: 900,000 VersionConflicts: 12
91%: Total: 1,000,000 Completed: 1,000,000
92%: Updated aliases: employees Remove: employees-v1 Add: employees-v2
97%: Total: 150 Completed: 150 (second pass)
98%: Old Docs: 1,000,000 New Docs: 1,000,012
99%: Deleted index: employees-v1
100%: Complete
```

### Monitoring Reindex in Migrations

When using reindex within a migration, combine progress reporting with lock renewal:

```csharp
public class ReindexMigration : MigrationBase
{
    private readonly IElasticConfiguration _configuration;

    public ReindexMigration(IElasticConfiguration configuration)
    {
        _configuration = configuration;
    }

    public override MigrationType MigrationType => MigrationType.VersionedAndResumable;
    public override int? Version => 15;

    public override async Task RunAsync(MigrationContext context)
    {
        await _configuration.ReindexAsync(async (progress, message) =>
        {
            context.Logger.LogInformation("Reindex {Progress}%: {Message}", progress, message);

            // Renew lock during long reindex operations
            await context.Lock.RenewAsync(TimeSpan.FromMinutes(30));
        });
    }
}
```

### Handling Reindex Failures

`configuration.ReindexAsync()` doesn't throw when an index can't be upgraded. After its retries it logs the error and goes on with the next index. Check the result, especially in a migration, which is recorded as completed otherwise:

```csharp
await configuration.ReindexAsync();

foreach (var index in configuration.Indexes.OfType<IVersionedIndex>())
{
    if (await index.GetCurrentVersionAsync() < index.Version)
        throw new InvalidOperationException($"Reindex of {index.Name} did not finish.");
}
```

Failed documents are stored in an error index for investigation:

```csharp
// After reindex, check for failures
var errorIndex = "employees-v2-error";
var existsResponse = await client.Indices.ExistsAsync(errorIndex);

if (existsResponse.Exists)
{
    var failures = await client.SearchAsync<object>(s => s
        .Index(errorIndex)
        .Size(100));

    foreach (var hit in failures.Hits)
    {
        _logger.LogError("Failed to reindex document: {Id}", hit.Id);
        // hit.Source contains: Index, Id, Version, Routing, Source, Cause, Status, Found
    }
}
```

## Running Jobs

### Manual Execution

```csharp
var job = new MaintainIndexesJob(configuration, lockProvider, loggerFactory);
var result = await job.RunAsync();

if (result.IsSuccess)
{
    Console.WriteLine("Maintenance completed");
}
else
{
    Console.WriteLine($"Maintenance failed: {result.Error}");
}
```

### Scheduled Execution

Use `AddCronJob` from the `Foundatio.Extensions.Hosting` package:

```csharp
services.AddCronJob<MaintainIndexesJob>("0 * * * *");   // Every hour
services.AddCronJob<BackupJob>("0 2 * * *");            // Daily at 02:00
services.AddCronJob<CleanupLogsJob>("0 3 * * *");       // Daily at 03:00
```

## Custom Jobs

### Index Statistics Job

```csharp
public class IndexStatisticsJob : IJob
{
    private readonly ElasticsearchClient _client;
    private readonly ILogger _logger;

    public IndexStatisticsJob(ElasticsearchClient client, ILogger<IndexStatisticsJob> logger)
    {
        _client = client;
        _logger = logger;
    }

    public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        var stats = await _client.Indices.StatsAsync(Indices.All, cancellationToken);

        foreach (var index in stats.Indices)
        {
            _logger.LogInformation(
                "Index {Name}: {Docs} docs, {Size} bytes",
                index.Key,
                index.Value.Primaries.Docs.Count,
                index.Value.Primaries.Store.SizeInBytes);
        }

        return JobResult.Success;
    }
}
```

### Health Check Job

```csharp
public class ElasticsearchHealthJob : IJob
{
    private readonly ElasticsearchClient _client;
    private readonly ILogger _logger;

    public ElasticsearchHealthJob(ElasticsearchClient client, ILogger<ElasticsearchHealthJob> logger)
    {
        _client = client;
        _logger = logger;
    }

    public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        var health = await _client.Cluster.HealthAsync();

        _logger.LogInformation(
            "Cluster health: {Status}, Nodes: {Nodes}, Shards: {Shards}",
            health.Status,
            health.NumberOfNodes,
            health.ActiveShards);

        if (health.Status == HealthStatus.Red)
        {
            _logger.LogError("Cluster is in RED status!");
            return JobResult.FromException(new Exception("Cluster health is RED"));
        }

        return JobResult.Success;
    }
}
```

### Data Archival Job

```csharp
public class ArchiveOldDataJob : IJob
{
    private readonly IEmployeeRepository _repository;
    private readonly IArchiveRepository _archiveRepository;
    private readonly ILogger _logger;

    public ArchiveOldDataJob(
        IEmployeeRepository repository,
        IArchiveRepository archiveRepository,
        ILogger<ArchiveOldDataJob> logger)
    {
        _repository = repository;
        _archiveRepository = archiveRepository;
        _logger = logger;
    }

    public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
    {
        var cutoffDate = DateTime.UtcNow.AddYears(-5);
        long archived = 0;

        await _repository.BatchProcessAsync(
            q => q.DateRange(null, cutoffDate, (Employee e) => e.TerminationDate),
            async batch =>
            {
                // Archive to cold storage
                await _archiveRepository.AddAsync(batch.Documents);

                // Remove from hot storage
                await _repository.RemoveAsync(batch.Documents);

                archived += batch.Documents.Count;
                _logger.LogInformation("Archived {Count} records", archived);

                return !cancellationToken.IsCancellationRequested;
            },
            o => o.IncludeSoftDeletes());

        _logger.LogInformation("Archival completed: {Total} records archived", archived);
        return JobResult.Success;
    }
}
```

## Job Patterns

### Retry with Backoff

```csharp
public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
{
    int retries = 3;
    TimeSpan delay = TimeSpan.FromSeconds(1);

    while (retries > 0)
    {
        try
        {
            await DoWorkAsync(cancellationToken);
            return JobResult.Success;
        }
        catch (Exception ex) when (retries > 1)
        {
            _logger.LogWarning(ex, "Job failed, retrying in {Delay}...", delay);
            await Task.Delay(delay, cancellationToken);
            delay *= 2;  // Exponential backoff
            retries--;
        }
    }

    return JobResult.FromException(new Exception("Job failed after retries"));
}
```

### Distributed Locking

```csharp
public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
{
    await using var lockHandle = await _lockProvider.TryAcquireAsync(
        "maintenance-job",
        TimeSpan.FromMinutes(30),
        acquireTimeout: TimeSpan.Zero);

    if (lockHandle is null)
    {
        _logger.LogInformation("Could not acquire lock, another instance is running");
        return JobResult.Success;
    }

    await DoMaintenanceAsync(cancellationToken);
    return JobResult.Success;
}
```

### Progress Reporting

```csharp
public async Task<JobResult> RunAsync(CancellationToken cancellationToken = default)
{
    long total = await _repository.CountAsync();
    long processed = 0;

    await _repository.BatchProcessAsync(
        q => q,
        async batch =>
        {
            await ProcessBatchAsync(batch);

            processed += batch.Documents.Count;
            var progress = (double)processed / total * 100;
            _logger.LogInformation("Progress: {Progress:F1}%", progress);

            return true;
        });

    return JobResult.Success;
}
```

## Best Practices

### 1. Use Distributed Locks

Use `TryAcquireAsync` and check for `null`, as in [Distributed Locking](#distributed-locking). `AcquireAsync` never returns `null`: it waits, and throws `LockAcquisitionTimeoutException` when the timeout ends.

### 2. Handle Cancellation

```csharp
while (!cancellationToken.IsCancellationRequested)
{
    await ProcessNextBatchAsync();
}
```

### 3. Log Progress

```csharp
_logger.LogInformation("Processed {Count} of {Total}", processed, total);
```

### 4. Use Appropriate Intervals

```csharp
// Maintenance: hourly or daily
// Snapshots: daily
// Cleanup: weekly
```

### 5. Monitor Job Health

```csharp
if (!result.IsSuccess)
{
    _metrics.IncrementCounter("job_failures", new { job = "maintenance" });
}
```

## Next Steps

- [Index Management](/guide/index-management) - Index configuration
- [Migrations](/guide/migrations) - Data migrations
- [Configuration](/guide/configuration) - Repository options
