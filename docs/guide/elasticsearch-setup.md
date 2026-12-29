# Elasticsearch Setup

This guide covers configuring Foundatio.Repositories for Elasticsearch, including connection setup, index configuration, and advanced options.

## Elasticsearch Configuration

The `ElasticConfiguration` class manages your Elasticsearch connection and indexes.

### Basic Configuration

```csharp
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Microsoft.Extensions.Logging;

public class MyElasticConfiguration : ElasticConfiguration
{
    public MyElasticConfiguration(ILoggerFactory loggerFactory)
        : base(loggerFactory: loggerFactory)
    {
        // Register indexes
        AddIndex(Employees = new EmployeeIndex(this));
        AddIndex(Projects = new ProjectIndex(this));
    }

    protected override NodePool CreateConnectionPool()
    {
        return new SingleNodePool(new Uri("http://localhost:9200"));
    }

    public EmployeeIndex Employees { get; }
    public ProjectIndex Projects { get; }
}
```

### Connection Pool Options

#### Single Node

For development or single-node clusters:

```csharp
protected override NodePool CreateConnectionPool()
{
    return new SingleNodePool(new Uri("http://localhost:9200"));
}
```

#### Multiple Nodes

For production clusters with multiple nodes:

```csharp
protected override NodePool CreateConnectionPool()
{
    var nodes = new[]
    {
        new Uri("http://es-node1:9200"),
        new Uri("http://es-node2:9200"),
        new Uri("http://es-node3:9200")
    };
    return new StaticNodePool(nodes);
}
```

#### Sniffing Connection Pool

Automatically discovers cluster nodes:

```csharp
protected override NodePool CreateConnectionPool()
{
    var nodes = new[] { new Uri("http://es-node1:9200") };
    return new SniffingNodePool(nodes);
}
```

### Connection Settings

Override `ConfigureSettings` to customize the client. Call `base.ConfigureSettings`, which turns on TCP keep-alive:

```csharp
protected override void ConfigureSettings(ElasticsearchClientSettings settings)
{
    base.ConfigureSettings(settings);

    // Enable detailed logging in development
    if (_environment.IsDevelopment())
    {
        settings.DisableDirectStreaming();
        settings.PrettyJson();
    }

    // Set default timeout
    settings.RequestTimeout(TimeSpan.FromSeconds(30));

    // Configure basic authentication
    settings.Authentication(new BasicAuthentication("username", "password"));

    // Or use API key
    settings.Authentication(new ApiKey("encoded-api-key"));
}
```

### Serialization

The client serializes documents with **System.Text.Json** and the options from [`ConfigureFoundatioRepositoryDefaults()`](/guide/upgrading-to-elastic-clients-elasticsearch#configurefoundatiorepositorydefaults). Override `CreateElasticClient` to use other options.

### Configuration with Dependency Injection

```csharp
public class MyElasticConfiguration : ElasticConfiguration
{
    private readonly IConfiguration _config;
    private readonly IWebHostEnvironment _env;

    public MyElasticConfiguration(
        IConfiguration config,
        IWebHostEnvironment env,
        ILoggerFactory loggerFactory)
        : base(loggerFactory: loggerFactory)
    {
        _config = config;
        _env = env;

        AddIndex(Employees = new EmployeeIndex(this));
    }

    protected override NodePool CreateConnectionPool()
    {
        var connectionString = _config.GetConnectionString("Elasticsearch")
            ?? "http://localhost:9200";
        return new SingleNodePool(new Uri(connectionString));
    }

    protected override void ConfigureSettings(ElasticsearchClientSettings settings)
    {
        base.ConfigureSettings(settings);

        if (_env.IsDevelopment())
        {
            settings.DisableDirectStreaming();
            settings.PrettyJson();
        }
    }

    public EmployeeIndex Employees { get; }
}
```

## Index Configuration

### Configuring Indexes

Call `ConfigureIndexesAsync` to create indexes, then `ReindexAsync` to upgrade indexes with an older version:

```csharp
var config = app.Services.GetRequiredService<MyElasticConfiguration>();
await config.ConfigureIndexesAsync(beginReindexingOutdated: false);
await config.ReindexAsync();
```

`ReindexAsync` copies every document of an outdated index and returns when it is done. For large indexes, call it from a job instead of at startup.

`ConfigureIndexesAsync` will:
1. Create indexes that don't exist
2. Update mappings for existing `Index<T>` and `VersionedIndex<T>` indexes (if compatible). Note: `DailyIndex`/`MonthlyIndex` existing partitions are **not** updated — see [Mapping Lifecycle](/guide/index-management#mapping-lifecycle).
3. Create aliases
4. Enqueue a reindex for each outdated index, if `beginReindexingOutdated` is `true` (the default). It throws `InvalidOperationException` if an index is outdated and the configuration has no work item queue.

When running at scale with multiple processes, `ConfigureIndexesAsync` uses a distributed lock and cache marker to prevent redundant Elasticsearch admin API calls. See [Index Management - Concurrency Protection](/guide/index-management#concurrency-protection) for details.

### Index Types

Foundatio.Repositories provides several index types:

| Type | Description | Use Case |
|------|-------------|----------|
| `Index<T>` | Basic index | Simple entities |
| `VersionedIndex<T>` | Schema versioning | Evolving schemas |
| `DailyIndex<T>` | Daily partitioning | Time-series data |
| `MonthlyIndex<T>` | Monthly partitioning | Time-series data |

See [Index Management](/guide/index-management) for detailed documentation.

## Index Mapping

### Basic Mapping

```csharp
public sealed class EmployeeIndex : VersionedIndex<Employee>
{
    public EmployeeIndex(IElasticConfiguration configuration)
        : base(configuration, "employees", version: 1) { }

    public override void ConfigureIndexMapping(TypeMappingDescriptor<Employee> map)
    {
        map
            .Dynamic(DynamicMapping.False)  // Disable dynamic mapping
            .Properties(p => p
                .SetupDefaults()  // Configure Id, CreatedUtc, UpdatedUtc, IsDeleted
                .Keyword(e => e.CompanyId)
                .Text(e => e.Name, t => t.AddKeywordAndSortFields())
                .IntegerNumber(e => e.Age)
            );
    }
}
```

::: warning Dynamic mapping is disabled
All index configurations should use `.Dynamic(DynamicMapping.False)`. This means any model field you want to query, filter, sort, or aggregate on **must** have an explicit mapping in `ConfigureIndexMapping`. Unmapped fields are stored in `_source` but never indexed -- queries against them silently return zero results with no error.

For details on how and when mappings are applied (including important differences between `VersionedIndex` and `DailyIndex`/`MonthlyIndex`), see [Mapping Lifecycle](/guide/index-management#mapping-lifecycle).
:::

### SetupDefaults Extension

The `SetupDefaults()` extension automatically configures common fields:

```csharp
.Properties(p => p.SetupDefaults())
```

This configures:
- `Id` as keyword (if `IIdentity`)
- `CreatedUtc` as date, with the alias `created` (if `IHaveCreatedDate`)
- `UpdatedUtc` as date, with the alias `updated` (if `IHaveDates`)
- `IsDeleted` as boolean, with the alias `deleted` (if `ISupportSoftDeletes`)
- `idx` as an object with dynamic mapping (if `IHaveCustomFields` or `IHaveVirtualCustomFields`)

`IVersioned.Version` isn't mapped. The repository reads it from the document's sequence number and primary term.

### Field Types

#### Keyword Fields

For exact matching and aggregations:

```csharp
.Keyword(e => e.Status)
```

#### Text Fields with Keywords

For full-text search with exact matching:

```csharp
.Text(e => e.Name, t => t.AddKeywordAndSortFields())
```

This creates:
- `name` - Analyzed text field
- `name.keyword` - Exact match keyword field
- `name.sort` - Normalized for sorting. It needs the normalizer that `AddSortNormalizer()` adds, see [Index Settings](#index-settings). Without it, creating the index fails with `normalizer [sort] not found`.

#### Nested Objects

```csharp
.Nested(e => e.Addresses, n => n
    .Properties(ap => ap
        .Keyword("city")
        .Keyword("country")
    ))
```

Fields mapped as `nested` are automatically wrapped in Elasticsearch `nested` queries and `nested` aggregations when queried through filter or aggregation expressions. See [Nested Queries](/guide/querying#nested-queries) and [Nested Field Aggregations](/guide/querying#nested-field-aggregations) for details and examples.

### Index Settings

```csharp
public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
{
    base.ConfigureIndex(idx.Settings(s => s
        .NumberOfShards(3)
        .NumberOfReplicas(1)
        .Analysis(a => a
            .AddSortNormalizer()
        )));
}
```

## Caching and Messaging

### Adding Cache Support

```csharp
using Foundatio.Caching;

public class MyElasticConfiguration : ElasticConfiguration
{
    public MyElasticConfiguration(
        ICacheClient cache,
        ILoggerFactory loggerFactory)
        : base(cacheClient: cache, loggerFactory: loggerFactory)
    {
        AddIndex(Employees = new EmployeeIndex(this));
    }

    // ...
}
```

### Adding Message Bus Support

```csharp
using Foundatio.Messaging;

public class MyElasticConfiguration : ElasticConfiguration
{
    public MyElasticConfiguration(
        ICacheClient cache,
        IMessageBus messageBus,
        ILoggerFactory loggerFactory)
        : base(cacheClient: cache, messageBus: messageBus, loggerFactory: loggerFactory)
    {
        AddIndex(Employees = new EmployeeIndex(this));
    }

    // ...
}
```

### Full Configuration Example

```csharp
public class MyElasticConfiguration : ElasticConfiguration
{
    private readonly IConfiguration _config;
    private readonly IWebHostEnvironment _env;

    public MyElasticConfiguration(
        IConfiguration config,
        IWebHostEnvironment env,
        ICacheClient cache,
        IMessageBus messageBus,
        ILoggerFactory loggerFactory)
        : base(cacheClient: cache, messageBus: messageBus, loggerFactory: loggerFactory)
    {
        _config = config;
        _env = env;

        AddIndex(Employees = new EmployeeIndex(this));
        AddIndex(Projects = new ProjectIndex(this));
        AddIndex(AuditLogs = new AuditLogIndex(this));
    }

    protected override NodePool CreateConnectionPool()
    {
        var connectionString = _config.GetConnectionString("Elasticsearch");
        if (string.IsNullOrEmpty(connectionString))
            connectionString = "http://localhost:9200";

        var uris = connectionString.Split(',').Select(s => new Uri(s.Trim()));

        if (uris.Count() == 1)
            return new SingleNodePool(uris.First());

        return new StaticNodePool(uris);
    }

    protected override void ConfigureSettings(ElasticsearchClientSettings settings)
    {
        base.ConfigureSettings(settings);

        if (_env.IsDevelopment())
        {
            settings.DisableDirectStreaming();
            settings.PrettyJson();
        }

        var username = _config["Elasticsearch:Username"];
        var password = _config["Elasticsearch:Password"];
        if (!string.IsNullOrEmpty(username))
            settings.Authentication(new BasicAuthentication(username, password));
    }

    public EmployeeIndex Employees { get; }
    public ProjectIndex Projects { get; }
    public AuditLogIndex AuditLogs { get; }
}
```

## Dependency Injection Registration

### Basic Registration

```csharp
services.AddSingleton<MyElasticConfiguration>();
services.AddSingleton<IEmployeeRepository, EmployeeRepository>();
```

### With Foundatio Services

```csharp
// Register Foundatio services
services.AddSingleton<ICacheClient>(new InMemoryCacheClient());
services.AddSingleton<IMessageBus>(new InMemoryMessageBus());

// Register Elasticsearch configuration
services.AddSingleton<MyElasticConfiguration>();

// Register repositories
services.AddSingleton<IEmployeeRepository, EmployeeRepository>();
services.AddSingleton<IProjectRepository, ProjectRepository>();
```

### Startup Configuration

```csharp
// In Program.cs or Startup.cs
var config = app.Services.GetRequiredService<MyElasticConfiguration>();
await config.ConfigureIndexesAsync(beginReindexingOutdated: false);
await config.ReindexAsync();
```

Or use a startup action from the `Foundatio.Extensions.Hosting` package:

```csharp
services.AddStartupAction("ConfigureElasticsearch", async sp =>
{
    var config = sp.GetRequiredService<MyElasticConfiguration>();
    await config.ConfigureIndexesAsync(beginReindexingOutdated: false);
    await config.ReindexAsync();
});
```

## Parent-Child Relationships

Elasticsearch supports parent-child relationships using join fields. This allows you to model hierarchical data where children are stored in the same index as parents but can be queried independently.

### Defining Parent-Child Documents

Implement `IParentChildDocument` for both parent and child entities:

```csharp
using System.Text.Json.Serialization;
using Elastic.Clients.Elasticsearch;
using Foundatio.Repositories.Elasticsearch;
using Foundatio.Repositories.Models;

// Parent document
public class Organization : IParentChildDocument, IHaveDates, ISupportSoftDeletes
{
    public string Id { get; set; }

    // IParentChildDocument - parent doesn't need a ParentId
    string IParentChildDocument.ParentId { get; set; }

    // Must be public and named "discriminator" in JSON
    [JsonPropertyName("discriminator")]
    public JoinField Discriminator { get; set; }

    public string Name { get; set; }
    public DateTime CreatedUtc { get; set; }
    public DateTime UpdatedUtc { get; set; }
    public bool IsDeleted { get; set; }
}

// Child document
public class Employee : IParentChildDocument, IHaveDates, ISupportSoftDeletes
{
    public string Id { get; set; }

    // Child must have ParentId
    public string ParentId { get; set; }

    [JsonPropertyName("discriminator")]
    public JoinField Discriminator { get; set; }

    public string Name { get; set; }
    public string Email { get; set; }
    public DateTime CreatedUtc { get; set; }
    public DateTime UpdatedUtc { get; set; }
    public bool IsDeleted { get; set; }
}
```

### Configuring the Index

Create a single index with a join field mapping. The relation names must be the lowercase type names:

```csharp
public sealed class OrganizationIndex : VersionedIndex
{
    public OrganizationIndex(IElasticConfiguration configuration)
        : base(configuration, "organizations", version: 1) { }

    public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
    {
        base.ConfigureIndex(idx
            .Settings(s => s.NumberOfReplicas(0).NumberOfShards(1))
            .Mappings<IParentChildDocument>(m => m
                .Properties(p => p
                    .SetupDefaults()
                    .Keyword(o => ((Organization)o).Name)
                    .Keyword(e => ((Employee)e).Email)
                    .Join(d => d.Discriminator, j => j
                        .Relations(r => r.Add("organization", new[] { "employee" }))
                    )
                )));
    }
}
```

### Creating Repositories

Create separate repositories for parent and child. Both set the join field before each write and filter their queries by it, because the index holds both types:

```csharp
// Parent repository
public class OrganizationRepository : ElasticRepositoryBase<Organization>
{
    public OrganizationRepository(OrganizationIndex index) : base(index)
    {
        BeforeQuery.AddHandler((_, args) =>
        {
            args.Query.Discriminator("organization");
            return Task.CompletedTask;
        });

        DocumentsChanging.AddHandler((_, args) =>
        {
            foreach (var document in args.Documents)
                document.Value.Discriminator = JoinField.Root<Organization>();

            return Task.CompletedTask;
        });
    }
}

// Child repository
public class EmployeeRepository : ElasticRepositoryBase<Employee>
{
    public EmployeeRepository(OrganizationIndex index) : base(index)
    {
        // Search for a document when its ID is used without routing
        HasParent = true;
        GetParentIdFunc = e => e.ParentId;

        BeforeQuery.AddHandler((_, args) =>
        {
            args.Query.Discriminator("employee");
            return Task.CompletedTask;
        });

        DocumentsChanging.AddHandler((_, args) =>
        {
            foreach (var document in args.Documents)
                document.Value.Discriminator = JoinField.Link<Employee>(document.Value.ParentId);

            return Task.CompletedTask;
        });
    }

    // Required for parent queries and for soft delete filtering on the parent
    protected override ICommandOptions<Employee> ConfigureOptions(ICommandOptions<Employee> options)
    {
        return base.ConfigureOptions(options).ParentDocumentType(typeof(Organization));
    }
}
```

### Working with Parent-Child Documents

```csharp
// Add parent
var org = await orgRepository.AddAsync(new Organization { Name = "Acme Corp" });

// Add child with parent reference
var employee = await employeeRepository.AddAsync(new Employee
{
    Name = "John Doe",
    Email = "john@acme.com",
    ParentId = org.Id  // Link to parent
});

// Get child by ID (requires routing for efficiency)
var emp = await employeeRepository.GetByIdAsync(new Id(employee.Id, org.Id));

// Or without routing (uses search fallback)
var emp = await employeeRepository.GetByIdAsync(employee.Id);

// Query children by parent, with the join name of the child
var employees = await employeeRepository.FindAsync(q => q.ParentId("employee", org.Id));
```

### Parent-Child Soft Delete Behavior

When a parent is soft-deleted, children are automatically filtered from queries:

```csharp
// Soft delete the parent
org.IsDeleted = true;
await orgRepository.SaveAsync(org, o => o.ImmediateConsistency());

// Children are now filtered (even though they're not deleted)
var count = await employeeRepository.CountAsync();  // Returns 0

// Restore parent
org.IsDeleted = false;
await orgRepository.SaveAsync(org, o => o.ImmediateConsistency());

// Children are visible again
var count = await employeeRepository.CountAsync();  // Returns children count
```

### Querying with Parent Filters

```csharp
// Find children where parent matches criteria
var results = await employeeRepository.FindAsync(q => q
    .ParentQuery(new RepositoryQuery<Organization>()
        .FieldEquals(o => o.Name, "Acme Corp")));
```

::: warning Routing Considerations
- Child documents are routed to the same shard as their parent using `ParentId`
- For best performance, always provide routing when getting children by ID: `new Id(childId, parentId)`
- Without routing, the repository falls back to a search query which is slower
:::

## Health Checks

Add an Elasticsearch health check:

```csharp
public class ElasticsearchHealthCheck : IHealthCheck
{
    private readonly MyElasticConfiguration _config;

    public ElasticsearchHealthCheck(MyElasticConfiguration config)
    {
        _config = config;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var response = await _config.Client.PingAsync(cancellationToken);
        return response.IsValidResponse
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy("Elasticsearch is not responding");
    }
}

services.AddHealthChecks().AddCheck<ElasticsearchHealthCheck>("elasticsearch");
```

## Next Steps

- [CRUD Operations](/guide/crud-operations) - Working with documents
- [Querying](/guide/querying) - Building queries
- [Index Management](/guide/index-management) - Advanced index configuration
- [Configuration](/guide/configuration) - Repository configuration options
