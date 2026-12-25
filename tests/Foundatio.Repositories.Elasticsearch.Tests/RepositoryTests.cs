using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Exceptionless.DateTimeExtensions;
using Foundatio.AsyncEx;
using Foundatio.Caching;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Resilience;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class RepositoryTests : ElasticRepositoryTestBase
{
    private readonly IEmployeeRepository _employeeRepository;
    private readonly IEmployeeWithDateMetaDataRepository _employeeWithDateMetaDataRepository;
    private readonly ILogEventRepository _dailyRepository;
    private readonly ILogEventRepository _dailyRepositoryWithNoCaching;
    private readonly IIdentityRepository _identityRepository;
    private readonly IIdentityRepository _identityRepositoryWithNoCaching;

    public RepositoryTests(ITestOutputHelper output) : base(output)
    {
        _dailyRepository = new DailyLogEventRepository(_configuration);
        _dailyRepositoryWithNoCaching = new DailyLogEventWithNoCachingRepository(_configuration);
        _employeeRepository = new EmployeeRepository(_configuration);
        _employeeWithDateMetaDataRepository = new EmployeeWithDateMetaDataRepository(_configuration);
        _identityRepository = new IdentityRepository(_configuration);
        _identityRepositoryWithNoCaching = new IdentityWithNoCachingRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        _logger.LogInformation("Starting init");
        await base.InitializeAsync();
        await RemoveDataAsync();
        _logger.LogInformation("Done removing data");
    }

    [Fact]
    public async Task AddAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Generate());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var disposables = new List<IDisposable>(2);
        var countdownEvent = new AsyncCountdownEvent(2);

        try
        {
            var identity2 = IdentityGenerator.Default;
            disposables.Add(_identityRepository.DocumentsAdding.AddSyncHandler((o, args) =>
            {
                Assert.Equal(identity2, args.Documents.First());
                countdownEvent.Signal();
            }));

            disposables.Add(_identityRepository.DocumentsAdded.AddSyncHandler((o, args) =>
            {
                Assert.Equal(identity2, args.Documents.First());
                countdownEvent.Signal();
            }));

            var result = await _identityRepository.AddAsync(identity2);
            Assert.Equal(IdentityGenerator.Default.Id, result.Id);

            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromMilliseconds(250)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task CanQueryByDeleted()
    {
        var employee1 = EmployeeGenerator.Default;
        employee1.IsDeleted = true;
        employee1 = await _employeeRepository.AddAsync(employee1, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        var allEmployees = await _employeeRepository.FindAsync(q => q, o => o.IncludeSoftDeletes());
        Assert.Equal(2, allEmployees.Total);

        var onlyDeleted = await _employeeRepository.FindAsync(q => q, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly));
        Assert.Equal(1, onlyDeleted.Total);
        Assert.Equal(employee1.Id, onlyDeleted.Documents.First().Id);

        var nonDeletedEmployees = await _employeeRepository.FindAsync(q => q, o => o.SoftDeleteMode(SoftDeleteQueryMode.ActiveOnly));
        Assert.Equal(1, nonDeletedEmployees.Total);
        Assert.NotEqual(employee1.Id, nonDeletedEmployees.Documents.First().Id);
    }

    [Fact]
    public async Task CanQueryByDeletedSearch()
    {
        var employee1 = EmployeeGenerator.Default;
        employee1.IsDeleted = true;
        employee1 = await _employeeRepository.AddAsync(employee1, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        var allEmployees = await _employeeRepository.FindAsync(q => q, o => o.IncludeSoftDeletes());
        Assert.Equal(2, allEmployees.Total);

        var onlyDeleted = await _employeeRepository.FindAsync(q => q.FilterExpression("isDeleted:true"), o => o.IncludeSoftDeletes());
        Assert.Equal(1, onlyDeleted.Total);
        Assert.Equal(employee1.Id, onlyDeleted.Documents.First().Id);

        var nonDeletedEmployees = await _employeeRepository.GetAllAsync();
        Assert.Equal(1, nonDeletedEmployees.Total);
        Assert.NotEqual(employee1.Id, nonDeletedEmployees.Documents.First().Id);
    }

    [Fact]
    public async Task QueryByIdsWorksWithSoftDeletedModes()
    {
        var employee1 = EmployeeGenerator.Default;
        employee1.IsDeleted = true;
        employee1 = await _employeeRepository.AddAsync(employee1, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());

        var employees = await _employeeRepository.FindAsync(q => q.Id(employee1.Id, employee2.Id));
        Assert.Equal(1, employees.Total);
        Assert.Equal(employee2.Id, employees.Documents.Single().Id);

        employees = await _employeeRepository.FindAsync(q => q.Id(employee1.Id, employee2.Id), o => o.IncludeSoftDeletes());
        Assert.Equal(2, employees.Total);

        employees = await _employeeRepository.FindAsync(q => q.Id(employee1.Id, employee2.Id), o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly));
        Assert.Equal(1, employees.Total);
        Assert.Equal(employee1.Id, employees.Documents.Single().Id);
    }

    [Fact]
    public async Task AddDuplicateAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        await Assert.ThrowsAsync<DuplicateDocumentException>(async () => await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency()));
        Assert.Equal(1, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task AddDuplicateCollectionAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identities = new List<Identity> {
            IdentityGenerator.Default,
            IdentityGenerator.Generate()
        };

        await Assert.ThrowsAsync<DuplicateDocumentException>(async () => await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency()));
        Assert.Equal(2, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task AddWithCachingAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.Cache());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task AddWithTimeSeriesAsync()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        Assert.Equal(log, await _dailyRepository.GetByIdAsync(log.Id));
    }

    [Fact]
    public async Task AddCollectionAsync()
    {
        var identity = IdentityGenerator.Generate();
        await _identityRepository.AddAsync(new List<Identity> { identity });
        Assert.NotNull(identity.Id);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id));
    }

    [Fact]
    public async Task AddCollectionWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1));
        var nowLog = LogEventGenerator.Default;

        var logs = new List<LogEvent> { yesterdayLog, nowLog };
        await _dailyRepository.AddAsync(logs, o => o.ImmediateConsistency());

        var results = await _dailyRepository.GetByIdsAsync(new List<string> { yesterdayLog.Id, nowLog.Id });
        Assert.Equal(logs, results.OrderBy(d => d.CreatedUtc).ToList());

        var getAllResults = await _dailyRepository.GetAllAsync();
        Assert.Equal(logs, getAllResults.Documents.OrderBy(d => d.CreatedUtc).ToList());
    }

    [Fact]
    public async Task AddCollectionWithCachingAsync()
    {
        var identity = IdentityGenerator.Generate();
        await _identityRepository.AddAsync(new List<Identity> { identity, IdentityGenerator.Generate() }, o => o.Cache());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task AddCollectionWithCacheKeyAsync()
    {
        var identity = IdentityGenerator.Generate();
        var identity2 = IdentityGenerator.Generate();
        await _identityRepository.AddAsync(new List<Identity> { identity, identity2 }, o => o.Cache());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var idsResult = await _identityRepository.GetByIdsAsync(new[] { identity.Id }, o => o.Cache());
        Assert.Equal(identity, idsResult.Single());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(new List<Identity> { identity, identity2 });
        Assert.Equal(0, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        idsResult = await _identityRepository.GetByIdsAsync(new[] { identity.Id, identity2.Id }, o => o.Cache());
        Assert.Equal(2, idsResult.Count);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        idsResult = await _identityRepository.GetByIdsAsync(new[] { identity.Id, identity2.Id }, o => o.Cache());
        Assert.Equal(2, idsResult.Count);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(5, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
    }

    [Fact]
    public async Task SaveAsync()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.Notifications(false));
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var disposables = new List<IDisposable>();
        var countdownEvent = new AsyncCountdownEvent(5);

        try
        {
            disposables.Add(_dailyRepository.DocumentsChanging.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First().Value);
                countdownEvent.Signal();
            }));
            disposables.Add(_dailyRepository.DocumentsChanged.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First().Value);
                countdownEvent.Signal();
            }));
            disposables.Add(_dailyRepository.DocumentsSaving.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First().Value);
                countdownEvent.Signal();
            }));
            disposables.Add(_dailyRepository.DocumentsSaved.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First().Value);
                countdownEvent.Signal();
            }));
            await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
            {
                Assert.Equal(nameof(LogEvent), msg.Type);
                Assert.Equal(log.Id, msg.Id);
                Assert.Equal(ChangeType.Saved, msg.ChangeType);
                countdownEvent.Signal();
                return Task.CompletedTask;
            }, TestCancellationToken);

            log.CompanyId = ObjectId.GenerateNewId().ToString();
            var result = await _dailyRepository.SaveAsync(log);
            Assert.Equal(log.CompanyId, result.CompanyId);

            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromSeconds(2)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task AddAndSaveAsync()
    {
        var logEntry = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.Notifications(false));
        Assert.NotNull(logEntry);
        Assert.NotNull(logEntry.Id);

        var disposables = new List<IDisposable>(4);
        var saveCountdownEvent = new AsyncCountdownEvent(2);
        var notificationCountdownEvent = new AsyncCountdownEvent(2);
        // Save requires an id to be set.
        var addedLog = LogEventGenerator.Generate(id: ObjectId.GenerateNewId().ToString());
        try
        {
            disposables.Add(_dailyRepository.DocumentsSaving.AddSyncHandler((o, args) =>
            {
                Assert.Equal(logEntry, args.Documents.First().Value);
                saveCountdownEvent.Signal();
            }));
            disposables.Add(_dailyRepository.DocumentsSaved.AddSyncHandler((o, args) =>
            {
                Assert.Equal(logEntry, args.Documents.First().Value);
                saveCountdownEvent.Signal();
            }));
            await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
            {
                Assert.Equal(nameof(LogEvent), msg.Type);
                Assert.True(msg.Id == logEntry.Id || msg.Id == addedLog.Id);
                Assert.Equal(ChangeType.Saved, msg.ChangeType);
                notificationCountdownEvent.Signal();
                return Task.CompletedTask;
            }, TestCancellationToken);

            logEntry.CompanyId = ObjectId.GenerateNewId().ToString();
            await _dailyRepository.SaveAsync(new List<LogEvent> { logEntry, addedLog });

            await notificationCountdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromSeconds(2)).Token);
            Assert.Equal(0, notificationCountdownEvent.CurrentCount);
            Assert.Equal(0, saveCountdownEvent.CurrentCount);
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task SaveWithOriginalFromOptions()
    {
        var original = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Notifications(false));
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
        Assert.Equal(0, _messageBus.MessagesSent);
        Assert.Equal(0, _employeeRepository.QueryCount);

        var copy = original.DeepClone();
        copy.Age = 30;
        await _employeeRepository.SaveAsync(copy, o => o.AddOriginals(original));

        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
        Assert.Equal(1, _messageBus.MessagesSent);
        Assert.Equal(0, _employeeRepository.QueryCount);
    }

    [Fact]
    public async Task AddAndSaveWithCacheAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.Cache());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        string cacheKey = _cache.Keys.Single();
        var cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        identity = await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache());
        Assert.NotNull(identity);
        Assert.Equal(2, _cache.Hits);

        cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        await _identityRepository.InvalidateCacheAsync(identity);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var result = await _identityRepository.SaveAsync(identity, o => o.Cache());
        Assert.NotNull(result);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);
    }

    [Fact]
    public async Task AddAndSaveWithCacheKeyAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.Cache());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var cache = new ScopedCacheClient(_cache, nameof(Identity));
        var cacheValue = await cache.GetAsync<IEnumerable<FindHit<Identity>>>(identity.Id);
        Assert.Equal(1, _cache.Hits);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        identity = await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache());
        Assert.NotNull(identity);
        Assert.Equal(2, _cache.Hits);

        await _identityRepository.InvalidateCacheAsync(identity);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var result = await _identityRepository.SaveAsync(identity, o => o.Cache());
        Assert.NotNull(result);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        cacheValue = await cache.GetAsync<IEnumerable<FindHit<Identity>>>(identity.Id);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);
    }

    [Fact]
    public Task SaveWithNoIdentityAsync()
    {
        var identity = IdentityGenerator.Generate();
        return Assert.ThrowsAsync<ArgumentException>(async () => await _identityRepository.SaveAsync(new List<Identity> { identity }, o => o.Cache()));
    }

    [Fact]
    public async Task SaveWithOutOfSyncIndexAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: utcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        Assert.Equal(1, await _dailyRepository.CountAsync());

        yesterdayLog.Message = "updated";
        await _dailyRepository.SaveAsync(yesterdayLog, o => o.ImmediateConsistency());

        Assert.Equal(1, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task CanGetAggregationsAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: utcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var result = await _dailyRepository.CountAsync(q => q.AggregationsExpression("cardinality:companyId max:createdUtc"));
        Assert.Equal(2, result.Aggregations.Count);
        var cardinalityAgg = result.Aggregations.Cardinality("cardinality_companyId");
        Assert.NotNull(cardinalityAgg);
        Assert.Equal(1, cardinalityAgg.Value.GetValueOrDefault());

        var maxAgg = result.Aggregations.Max<DateTime>("max_createdUtc");
        Assert.NotNull(maxAgg);
        Assert.True(yesterdayLog.CreatedUtc.Subtract(maxAgg.Value).TotalSeconds < 1);
    }

    [Fact]
    public async Task CanGetDateAggregationAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: utcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var result = await _dailyRepository.CountAsync(q => q.AggregationsExpression("date:(createdUtc min:createdUtc)"));
        Assert.Single(result.Aggregations);
        var dateAgg = result.Aggregations.DateHistogram("date_createdUtc");
        Assert.NotNull(dateAgg);
        Assert.Single(dateAgg.Buckets);
        Assert.Equal(utcNow.AddDays(-1).Date, dateAgg.Buckets.First().Date);
        var minAgg = dateAgg.Buckets.First().Aggregations.Min<DateTime>("min_createdUtc");
        Assert.NotNull(minAgg);
        Assert.Equal(utcNow.AddDays(-1).Floor(TimeSpan.FromMilliseconds(1)), minAgg.Value.Floor(TimeSpan.FromMilliseconds(1)));

        result = await _dailyRepository.CountAsync(q => q.AggregationsExpression("date:(createdUtc~1h^-3h min:createdUtc)"));
        Assert.Single(result.Aggregations);
        dateAgg = result.Aggregations.DateHistogram("date_createdUtc");
        Assert.NotNull(dateAgg);
        Assert.Single(dateAgg.Buckets);
    }

    [Fact]
    public async Task CanGetGeoGridAggregationAsync()
    {
        var utcNow = DateTime.UtcNow;
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: utcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(), o => o.ImmediateConsistency());

        var result = await _employeeRepository.CountAsync(q => q.AggregationsExpression("geogrid:(location~6 max:age)"));
        Assert.Single(result.Aggregations);
        var geoAgg = result.Aggregations.GeoHash("geogrid_location");
        Assert.NotNull(geoAgg);
        Assert.InRange(geoAgg.Buckets.Count, 1, 11);
    }

    [Fact]
    public async Task SaveWithCachingAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.Cache());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(identity);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        identity = await _identityRepository.SaveAsync(identity, o => o.Cache());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task SaveCollectionAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate(ObjectId.GenerateNewId().ToString()) };
        await _identityRepository.SaveAsync(identities);

        var results = await _identityRepository.GetByIdsAsync(identities.Select(i => i.Id).ToList());
        Assert.Equal(2, results.Count);
    }

    [Fact]
    public async Task SaveCollectionWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1));
        var nowLog = LogEventGenerator.Default;

        var logs = new List<LogEvent> { yesterdayLog, nowLog };
        await _dailyRepository.AddAsync(logs);

        foreach (var logEvent in logs)
            logEvent.Message = "updated";

        await _dailyRepository.SaveAsync(logs);

        var results = await _dailyRepository.GetByIdsAsync(new List<string> { yesterdayLog.Id, nowLog.Id });
        Assert.Equal(logs, results.OrderBy(d => d.CreatedUtc).ToList());
    }

    [Fact]
    public async Task SaveCollectionWithCachingAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate() };
        await _identityRepository.AddAsync(identities, o => o.Cache());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(identities);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.SaveAsync(identities, o => o.Cache());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var results = await _identityRepository.GetByIdsAsync(new Ids(identities.Select(i => i.Id)), o => o.Cache());
        Assert.Equal(2, results.Count);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task AddAsync_WithMockedTimeProvider_ShouldSetExactTimes()
    {
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var expectedTime = timeProvider.GetUtcNow().UtcDateTime;
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);

        Assert.Equal(expectedTime, employee.CreatedUtc);
        Assert.Equal(expectedTime, employee.UpdatedUtc);

        var createdUtc = employee.CreatedUtc;
        var updatedUtc = employee.UpdatedUtc;
        employee.Name = Guid.NewGuid().ToString();
        timeProvider.Advance(TimeSpan.FromMilliseconds(100));
        var updatedExpectedTime = timeProvider.GetUtcNow().UtcDateTime;

        employee = await _employeeRepository.SaveAsync(employee);

        Assert.Equal(createdUtc, employee.CreatedUtc);
        Assert.Equal(updatedExpectedTime, employee.UpdatedUtc);
        Assert.True(updatedUtc < employee.UpdatedUtc, $"Previous UpdatedUtc: {updatedUtc} Current UpdatedUtc: {employee.UpdatedUtc}");
    }

    [Fact]
    public async Task AddAsync_WithFutureMockedTimeProvider_ShouldRespectMockedTime()
    {
        // Arrange
        var futureTime = new DateTimeOffset(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(futureTime);
        _configuration.TimeProvider = timeProvider;

        // Act
        var expectedTime = timeProvider.GetUtcNow().UtcDateTime;
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);

        // Assert
        // These assertions will fail if SetDates/SetCreatedDates doesn't receive the TimeProvider
        // because the extension methods default to TimeProvider.System and will see the future
        // date as "in the future" and overwrite it with the real system time
        Assert.Equal(expectedTime, employee.CreatedUtc);
        Assert.Equal(expectedTime, employee.UpdatedUtc);
    }

    [Fact]
    public async Task SaveAsync_WithFutureMockedTimeProvider_ShouldRespectMockedTime()
    {
        // Arrange
        var futureTime = new DateTimeOffset(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(futureTime);
        _configuration.TimeProvider = timeProvider;

        var expectedTime = timeProvider.GetUtcNow().UtcDateTime;
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);

        Assert.Equal(expectedTime, employee.CreatedUtc);
        Assert.Equal(expectedTime, employee.UpdatedUtc);

        var createdUtc = employee.CreatedUtc;
        employee.Name = Guid.NewGuid().ToString();
        timeProvider.Advance(TimeSpan.FromHours(1));
        var updatedExpectedTime = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        employee = await _employeeRepository.SaveAsync(employee);

        // Assert
        // CreatedUtc should remain unchanged, UpdatedUtc should reflect the advanced time
        Assert.Equal(createdUtc, employee.CreatedUtc);
        Assert.Equal(updatedExpectedTime, employee.UpdatedUtc);
    }

    [Fact]
    public async Task AddAsync_IHaveCreatedDateWithFutureMockedTimeProvider_ShouldRespectMockedTime()
    {
        // Arrange
        var futureTime = new DateTimeOffset(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(futureTime);
        _configuration.TimeProvider = timeProvider;

        var expectedTime = timeProvider.GetUtcNow().UtcDateTime;
        var logEvent = new LogEvent { Message = "test", CompanyId = LogEventGenerator.DefaultCompanyId, Date = futureTime };

        // Act
        logEvent = await _dailyRepository.AddAsync(logEvent);

        // Assert
        // This will fail if SetCreatedDates doesn't receive the TimeProvider, because it defaults
        // to TimeProvider.System which sees the future date as "in the future" and overwrites it
        Assert.Equal(expectedTime, logEvent.CreatedUtc);
    }

    [Fact]
    public async Task CannotSetFutureCreatedAndModifiedTimesAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(createdUtc: DateTime.MaxValue, updatedUtc: DateTime.MaxValue));
        Assert.True(employee.CreatedUtc != DateTime.MaxValue);
        Assert.True(employee.UpdatedUtc != DateTime.MaxValue);

        employee.CreatedUtc = DateTime.MaxValue;
        employee.UpdatedUtc = DateTime.MaxValue;

        employee = await _employeeRepository.SaveAsync(employee);
        Assert.True(employee.CreatedUtc != DateTime.MaxValue);
        Assert.True(employee.UpdatedUtc != DateTime.MaxValue);
    }

    [Fact]
    public async Task JsonPatchAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;
        var originalUpdatedUtc = employee.UpdatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(patch));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(expectedUpdatedUtc, employee.UpdatedUtc);
        Assert.True(employee.UpdatedUtc > originalUpdatedUtc, $"UpdatedUtc should have advanced: original={originalUpdatedUtc} current={employee.UpdatedUtc}");
    }

    [Fact]
    public async Task JsonPatchAllAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employees = EmployeeGenerator.GenerateEmployees(10);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var originalCreatedDates = employees.ToDictionary(e => e.Id, e => e.CreatedUtc);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAllAsync(q => q, new JsonPatch(patch));

        // Assert
        var results = await _employeeRepository.GetAllAsync(o => o.PageLimit(100).ImmediateConsistency());
        Assert.Equal(10, results.Documents.Count);
        foreach (var doc in results.Documents)
        {
            Assert.Equal("Patched", doc.Name);
            Assert.Equal(originalCreatedDates[doc.Id], doc.CreatedUtc);
            Assert.Equal(expectedUpdatedUtc, doc.UpdatedUtc);
        }
    }

    [Fact]
    public async Task ActionPatchAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;
        var originalUpdatedUtc = employee.UpdatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Patched"));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(expectedUpdatedUtc, employee.UpdatedUtc);
        Assert.True(employee.UpdatedUtc > originalUpdatedUtc, $"UpdatedUtc should have advanced: original={originalUpdatedUtc} current={employee.UpdatedUtc}");
    }

    [Fact]
    public async Task ActionPatchAllAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employees = EmployeeGenerator.GenerateEmployees(10);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var originalCreatedDates = employees.ToDictionary(e => e.Id, e => e.CreatedUtc);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        await _employeeRepository.PatchAllAsync(q => q, new ActionPatch<Employee>(e => e.Name = "Patched"));

        // Assert
        var results = await _employeeRepository.GetAllAsync(o => o.PageLimit(100).ImmediateConsistency());
        Assert.Equal(10, results.Documents.Count);
        foreach (var doc in results.Documents)
        {
            Assert.Equal("Patched", doc.Name);
            Assert.Equal(originalCreatedDates[doc.Id], doc.CreatedUtc);
            Assert.Equal(expectedUpdatedUtc, doc.UpdatedUtc);
        }
    }

    [Fact]
    public async Task ScriptPatchAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;
        var originalUpdatedUtc = employee.UpdatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act — only change name, do NOT include updatedUtc in script
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched';"));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(expectedUpdatedUtc, employee.UpdatedUtc);
        Assert.True(employee.UpdatedUtc > originalUpdatedUtc, $"UpdatedUtc should have advanced: original={originalUpdatedUtc} current={employee.UpdatedUtc}");
    }

    [Fact]
    public async Task ScriptPatchAsync_WhenClockIsBehindStoredUpdatedUtc_KeepsNewerUpdatedUtc()
    {
        // Arrange
        var storedUpdatedUtc = new DateTime(2025, 1, 1, 0, 5, 0, DateTimeKind.Utc);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc);
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc.AddMinutes(-5));

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched';"));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.True(modified);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(storedUpdatedUtc, employee.UpdatedUtc);
    }

    [Fact]
    public async Task ScriptPatchAsync_WhenScriptClearsUpdatedUtc_SetsCurrentTime()
    {
        // Arrange
        var storedUpdatedUtc = new DateTime(2025, 1, 1, 0, 5, 0, DateTimeKind.Utc);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc);
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var patchUtc = storedUpdatedUtc.AddMinutes(-5);
        _configuration.TimeProvider = new FakeTimeProvider(patchUtc);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched'; ctx._source.updatedUtc = null;"));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(patchUtc, employee.UpdatedUtc);
    }

    [Fact]
    public async Task ScriptPatchAllAsync_WhenClockIsBehindStoredUpdatedUtc_KeepsNewerUpdatedUtc()
    {
        // Arrange
        var storedUpdatedUtc = new DateTime(2025, 1, 1, 0, 5, 0, DateTimeKind.Utc);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc);
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc.AddMinutes(-5));

        // Act
        long modified = await _employeeRepository.PatchAllAsync(q => q.Id(employee.Id), new ScriptPatch("ctx._source.name = 'Patched';"), o => o.ImmediateConsistency());

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.Equal(1, modified);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(storedUpdatedUtc, employee.UpdatedUtc);
    }

    [Fact]
    public async Task PartialPatchAsync_WithNameChange_SetsUpdatedUtcAndPreservesCreatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;
        var originalUpdatedUtc = employee.UpdatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdatedUtc = timeProvider.GetUtcNow().UtcDateTime;

        // Act — only provide name, do NOT include updatedUtc in partial
        await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { name = "Patched" }));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(expectedUpdatedUtc, employee.UpdatedUtc);
        Assert.True(employee.UpdatedUtc > originalUpdatedUtc, $"UpdatedUtc should have advanced: original={originalUpdatedUtc} current={employee.UpdatedUtc}");
    }

    [Fact]
    public async Task ScriptPatchAsync_WithCallerProvidedUpdatedUtc_UsesCallerValue()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var callerProvidedTime = new DateTime(2020, 6, 15, 12, 0, 0, DateTimeKind.Utc);

        // Act — caller explicitly includes updatedUtc in params; auto-injection should be skipped
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched'; ctx._source.updatedUtc = params.updatedUtc;")
        {
            Params = new Dictionary<string, object> { ["updatedUtc"] = callerProvidedTime }
        });

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(callerProvidedTime, employee.UpdatedUtc);
    }

    [Fact]
    public async Task PartialPatchAsync_WithCallerProvidedUpdatedUtc_UsesCallerValue()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        var originalCreatedUtc = employee.CreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var callerProvidedTime = new DateTime(2020, 6, 15, 12, 0, 0, DateTimeKind.Utc);

        // Act — caller explicitly includes updatedUtc in partial; auto-injection should be skipped
        await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { name = "Patched", updatedUtc = callerProvidedTime }));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal(originalCreatedUtc, employee.CreatedUtc);
        Assert.Equal(callerProvidedTime, employee.UpdatedUtc);
    }

    [Fact]
    public async Task AddAsync_WithDateMetaDataModel_SetsNestedCreatedAndUpdatedDates()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;
        var expectedTime = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(expectedTime, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedTime, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task SaveAsync_WithDateMetaDataModel_AdvancesNestedDateUpdatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdated = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        employee.Name = "Saved";
        await _employeeWithDateMetaDataRepository.SaveAsync(employee);

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Saved", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedUpdated, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task JsonPatchAsync_WithDateMetaDataModel_SetsNestedDateUpdatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdated = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "JsonPatched" });
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id, new JsonPatch(patch));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("JsonPatched", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedUpdated, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task ActionPatchAsync_WithDateMetaDataModel_SetsNestedDateUpdatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdated = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id,
            new ActionPatch<EmployeeWithDateMetaData>(e => e.Name = "ActionPatched"));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("ActionPatched", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedUpdated, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task ScriptPatchAsync_WithDateMetaDataModel_SetsNestedDateUpdatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdated = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id,
            new ScriptPatch("ctx._source.name = 'ScriptPatched';"));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("ScriptPatched", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedUpdated, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task ScriptPatchAsync_WithDateMetaDataModelAndClockBehind_KeepsNewerNestedDateUpdatedUtc()
    {
        // Arrange
        var storedUpdatedUtc = new DateTime(2025, 1, 1, 0, 5, 0, DateTimeKind.Utc);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc);
        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        _configuration.TimeProvider = new FakeTimeProvider(storedUpdatedUtc.AddMinutes(-5));

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'ScriptPatched';"));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("ScriptPatched", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(storedUpdatedUtc, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task PartialPatchAsync_WithDateMetaDataModel_SetsNestedDateUpdatedUtc()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var expectedUpdated = timeProvider.GetUtcNow().UtcDateTime;

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id,
            new PartialPatch(new { name = "PartialPatched" }));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("PartialPatched", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(expectedUpdated, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task ScriptPatchAsync_WithCallerProvidedNestedDate_UsesCallerValue()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var callerProvidedTime = new DateTime(2020, 6, 15, 12, 0, 0, DateTimeKind.Utc);

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id,
            new ScriptPatch("ctx._source.name = 'CallerScript'; ctx._source.metaData.dateUpdatedUtc = params.dateUpdatedUtc;")
            {
                Params = new Dictionary<string, object> { ["dateUpdatedUtc"] = callerProvidedTime }
            });

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("CallerScript", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(callerProvidedTime, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task PartialPatchAsync_WithCallerProvidedNestedDate_UsesCallerValue()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        _configuration.TimeProvider = timeProvider;

        var employee = await _employeeWithDateMetaDataRepository.AddAsync(EmployeeWithDateMetaDataGenerator.Default);
        Assert.NotNull(employee.MetaData);
        var originalCreated = employee.MetaData.DateCreatedUtc;

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        var callerProvidedTime = new DateTime(2020, 6, 15, 12, 0, 0, DateTimeKind.Utc);

        // Act
        await _employeeWithDateMetaDataRepository.PatchAsync(employee.Id,
            new PartialPatch(new { metaData = new { dateUpdatedUtc = callerProvidedTime }, name = "CallerPartial" }));

        // Assert
        employee = await _employeeWithDateMetaDataRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("CallerPartial", employee.Name);
        Assert.NotNull(employee.MetaData);
        Assert.Equal(originalCreated, employee.MetaData.DateCreatedUtc);
        Assert.Equal(callerProvidedTime, employee.MetaData.DateUpdatedUtc);
    }

    [Fact]
    public async Task JsonPatchAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(patch));

        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal("1:1", employee.Version);
    }

    [Fact]
    public async Task JsonPatchAllAsync()
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(100), o => o.ImmediateConsistency());
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAllAsync(q => q, new JsonPatch(patch));

        var employees = await _employeeRepository.GetAllAsync(o => o.PageLimit(1000).ImmediateConsistency());
        Assert.Equal(100, employees.Documents.Count);
        Assert.True(employees.Documents.All(e => e.Name == "Patched"));
    }

    [Fact]
    public async Task ConcurrentJsonPatchAsync()
    {
        var resetEvent = new AutoResetEvent(false);
        var cts = new CancellationTokenSource();

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache(false));
        string employeeId = employee.Id;
        _ = Parallel.ForEachAsync(Enumerable.Range(1, 100), new ParallelOptions { MaxDegreeOfParallelism = 2, CancellationToken = cts.Token }, async (iteration, ct) =>
        {
            var e = await _employeeRepository.GetByIdAsync(employeeId, o => o.Cache(false));
            Assert.NotNull(e);
            resetEvent.Set();
            e.CompanyName = $"Company {iteration}";
            try
            {
                await _employeeRepository.SaveAsync(e, o => o.Cache(false));
                _logger.LogInformation("Set company {Iteration}", iteration);
            }
            catch (VersionConflictDocumentException)
            {
                _logger.LogInformation("Got version conflict {Iteration}", iteration);
            }
        });

        _logger.LogInformation("Saving name");
        resetEvent.WaitOne();
        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        resetEvent.WaitOne();
        employee.Name = "Saved";
        try
        {
            await _employeeRepository.SaveAsync(employee, o => o.Cache(false));
            _logger.LogInformation("Saved name");
        }
        catch (VersionConflictDocumentException)
        {
            _logger.LogInformation("Conflict attempting to save name");
        }

        resetEvent.WaitOne();
        _logger.LogInformation("Patching name");
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(patch));
        _logger.LogInformation("Done patching name");

        await cts.CancelAsync();
        await Task.Delay(100, TestCancellationToken);

        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        _logger.LogInformation("Got employee with company {CompanyName}", employee.CompanyName);
        Assert.NotEqual(EmployeeGenerator.Default.CompanyName, employee.CompanyName);
    }

    [Fact]
    public async Task ConcurrentJsonPatchAllAsync()
    {
        var resetEvent = new AutoResetEvent(false);
        var cts = new CancellationTokenSource();

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache(false));
        string employeeId = employee.Id;
        _ = Parallel.ForEachAsync(Enumerable.Range(1, 100), new ParallelOptions { MaxDegreeOfParallelism = 2, CancellationToken = cts.Token }, async (iteration, ct) =>
        {
            var e = await _employeeRepository.GetByIdAsync(employeeId, o => o.Cache(false));
            Assert.NotNull(e);
            resetEvent.Set();
            e.CompanyName = $"Company {iteration}";
            try
            {
                await _employeeRepository.SaveAsync(e, o => o.Cache(false));
                _logger.LogInformation("Set company {Iteration}", iteration);
            }
            catch (VersionConflictDocumentException)
            {
                _logger.LogInformation("Got version conflict {Iteration}", iteration);
            }
        });

        _logger.LogInformation("Saving name");
        resetEvent.WaitOne();
        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        resetEvent.WaitOne();
        employee.Name = "Saved";
        try
        {
            await _employeeRepository.SaveAsync(employee, o => o.Cache(false));
            _logger.LogInformation("Saved name");
        }
        catch (VersionConflictDocumentException)
        {
            _logger.LogInformation("Conflict attempting to save name");
        }

        resetEvent.WaitOne();
        _logger.LogInformation("Patching name");
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Patched" });
        await _employeeRepository.PatchAllAsync(q => q.Age(EmployeeGenerator.Default.Age), new JsonPatch(patch), o => o.ImmediateConsistency());
        _logger.LogInformation("Done patching name");

        await cts.CancelAsync();
        await Task.Delay(100, TestCancellationToken);

        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        _logger.LogInformation("Got employee with company {CompanyName}", employee.CompanyName);
        Assert.NotEqual(EmployeeGenerator.Default.CompanyName, employee.CompanyName);
    }

    [Fact]
    public async Task PartialPatchAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { name = "Patched" }));

        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal("1:1", employee.Version);
    }

    /// <summary>
    /// Verifies that PartialPatch can set fields to null now that the ES client (8.19.22+)
    /// routes internal types through RequestResponseSerializer (elastic/elasticsearch-net#8763).
    /// The source serializer uses DefaultIgnoreCondition.Never to preserve null values.
    /// </summary>
    [Fact]
    public async Task PartialPatchAsync_WithNullField_ClearsValue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "OriginalCompany"));
        Assert.Equal("OriginalCompany", employee.CompanyName);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { companyName = (string?)null }));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Null(employee.CompanyName);
    }

    /// <summary>
    /// Verifies that ScriptPatch can set fields to null, working around the PartialPatch limitation.
    /// </summary>
    [Fact]
    public async Task ScriptPatchAsync_WithNullField_ClearsValue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "OriginalCompany"));
        Assert.Equal("OriginalCompany", employee.CompanyName);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.companyName = null;"));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Null(employee.CompanyName);
    }

    /// <summary>
    /// Verifies that JsonPatch can set fields to null, working around the PartialPatch limitation.
    /// </summary>
    [Fact]
    public async Task JsonPatchAsync_WithNullReplaceValue_ClearsValue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "OriginalCompany"));
        Assert.Equal("OriginalCompany", employee.CompanyName);

        // Act
        var patch = new PatchDocument(new ReplaceOperation { Path = "companyName", Value = null });
        await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(patch));

        // Assert
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Null(employee.CompanyName);
    }

    [Fact]
    public async Task ScriptPatchAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched';"));

        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal("1:1", employee.Version);
    }

    [Fact]
    public async Task ConcurrentScriptPatchAsync()
    {
        var resetEvent = new AutoResetEvent(false);
        var cts = new CancellationTokenSource();

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache(false));
        string employeeId = employee.Id;
        _ = Parallel.ForEachAsync(Enumerable.Range(1, 100), new ParallelOptions { MaxDegreeOfParallelism = 2, CancellationToken = cts.Token }, async (iteration, ct) =>
        {
            var e = await _employeeRepository.GetByIdAsync(employeeId, o => o.Cache(false));
            Assert.NotNull(e);
            resetEvent.Set();
            e.CompanyName = $"Company {iteration}";
            try
            {
                await _employeeRepository.SaveAsync(e, o => o.Cache(false));
                _logger.LogInformation("Set company {Iteration}", iteration);
            }
            catch (VersionConflictDocumentException)
            {
                _logger.LogInformation("Got version conflict {Iteration}", iteration);
            }
        });

        _logger.LogInformation("Saving name");
        resetEvent.WaitOne();
        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        resetEvent.WaitOne();
        employee.Name = "Saved";
        try
        {
            await _employeeRepository.SaveAsync(employee, o => o.Cache(false));
            _logger.LogInformation("Saved name");
        }
        catch (VersionConflictDocumentException)
        {
            _logger.LogInformation("Conflict attempting to save name");
        }

        resetEvent.WaitOne();
        _logger.LogInformation("Patching name");
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Patched';"));
        _logger.LogInformation("Done patching name");

        await cts.CancelAsync();
        await Task.Delay(100, TestCancellationToken);

        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        _logger.LogInformation("Got employee with company {CompanyName}", employee.CompanyName);
        Assert.NotEqual(EmployeeGenerator.Default.CompanyName, employee.CompanyName);
    }

    [Fact]
    public async Task ActionPatchAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default);
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Patched"));

        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        Assert.Equal("1:1", employee.Version);
    }

    [Fact]
    public async Task ActionPatchAllAsync()
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(100), o => o.ImmediateConsistency());
        await _employeeRepository.PatchAllAsync(q => q, new ActionPatch<Employee>(e => e.Name = "Patched"));

        var employees = await _employeeRepository.GetAllAsync(o => o.PageLimit(1000).ImmediateConsistency());
        Assert.Equal(100, employees.Documents.Count);
        Assert.True(employees.Documents.All(e => e.Name == "Patched"));
    }

    [Fact]
    public async Task ConcurrentActionPatchAsync()
    {
        var resetEvent = new AutoResetEvent(false);
        var cts = new CancellationTokenSource();

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache(false));
        string employeeId = employee.Id;
        _ = Parallel.ForEachAsync(Enumerable.Range(1, 100), new ParallelOptions { MaxDegreeOfParallelism = 2, CancellationToken = cts.Token }, async (iteration, ct) =>
        {
            var e = await _employeeRepository.GetByIdAsync(employeeId, o => o.Cache(false));
            Assert.NotNull(e);
            resetEvent.Set();
            e.CompanyName = $"Company {iteration}";
            try
            {
                await _employeeRepository.SaveAsync(e, o => o.Cache(false));
                _logger.LogInformation("Set company {Iteration}", iteration);
            }
            catch (VersionConflictDocumentException)
            {
                _logger.LogInformation("Got version conflict {Iteration}", iteration);
            }
        });

        _logger.LogInformation("Saving name");
        resetEvent.WaitOne();
        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        resetEvent.WaitOne();
        employee.Name = "Saved";
        try
        {
            await _employeeRepository.SaveAsync(employee, o => o.Cache(false));
            _logger.LogInformation("Saved name");
        }
        catch (VersionConflictDocumentException)
        {
            _logger.LogInformation("Conflict attempting to save name");
        }

        resetEvent.WaitOne();
        _logger.LogInformation("Patching name");
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Patched"));
        _logger.LogInformation("Done patching name");

        await cts.CancelAsync();
        await Task.Delay(100, TestCancellationToken);

        employee = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.NotNull(employee);
        Assert.Equal(EmployeeGenerator.Default.Age, employee.Age);
        Assert.Equal("Patched", employee.Name);
        _logger.LogInformation("Got employee with company {CompanyName}", employee.CompanyName);
        Assert.NotEqual(EmployeeGenerator.Default.CompanyName, employee.CompanyName);
    }

    [Fact]
    public async Task ScriptPatchAllAsync()
    {
        var utcNow = DateTime.UtcNow;
        var logs = new List<LogEvent> {
            LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1), companyId: "1"),
            LogEventGenerator.Generate(createdUtc: utcNow, companyId: "1"),
            LogEventGenerator.Generate(createdUtc: utcNow, companyId: "2"),
        };

        await _dailyRepository.AddAsync(logs, o => o.Cache().ImmediateConsistency());
        Assert.Equal(5, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Equal(3, await _dailyRepository.IncrementValueAsync(logs.Select(l => l.Id).ToArray()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var results = await _dailyRepository.GetAllByCompanyAsync("1");
        Assert.Equal(2, results.Documents.Count);
        foreach (var document in results.Documents)
        {
            Assert.Equal("1", document.CompanyId);
            Assert.Equal(1, document.Value);
        }

        await _dailyRepository.SaveAsync(logs, o => o.Cache().ImmediateConsistency());

        results = await _dailyRepository.GetAllByCompanyAsync("1");
        Assert.Equal(2, results.Documents.Count);
        foreach (var document in results.Documents)
        {
            Assert.Equal("1", document.CompanyId);
            Assert.Equal(0, document.Value);
        }
    }

    [Fact]
    public async Task ScriptPatchAllWithNoCacheAsync()
    {
        var utcNow = DateTime.UtcNow;
        var logs = new List<LogEvent> {
            LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1), companyId: "1"),
            LogEventGenerator.Generate(createdUtc: utcNow, companyId: "1"),
            LogEventGenerator.Generate(createdUtc: utcNow, companyId: "2"),
        };

        await _dailyRepositoryWithNoCaching.AddAsync(logs, o => o.ImmediateConsistency());
        Assert.Equal(3, await _dailyRepositoryWithNoCaching.IncrementValueAsync(q => q.Id(logs.Select(l => l.Id).ToArray())));

        var results = await _dailyRepositoryWithNoCaching.GetAllByCompanyAsync("1");
        Assert.Equal(2, results.Documents.Count);
        foreach (var document in results.Documents)
        {
            Assert.Equal("1", document.CompanyId);
            Assert.Equal(1, document.Value);
        }

        await _dailyRepositoryWithNoCaching.SaveAsync(logs, o => o.ImmediateConsistency());

        results = await _dailyRepositoryWithNoCaching.GetAllByCompanyAsync("1");
        Assert.Equal(2, results.Documents.Count);
        foreach (var document in results.Documents)
        {
            Assert.Equal("1", document.CompanyId);
            Assert.Equal(0, document.Value);
        }
    }

    [Fact]
    public async Task PatchAllBulkAsync()
    {
        Log.SetLogLevel<DailyLogEventRepository>(LogLevel.Warning);
        const int COUNT = 1000;
        const int BATCH_SIZE = 250;
        int added = 0;
        do
        {
            await _dailyRepository.AddAsync(LogEventGenerator.GenerateLogs(BATCH_SIZE));
            added += BATCH_SIZE;
        } while (added < COUNT);
        await _client.Indices.RefreshAsync(_configuration.DailyLogEvents.Name, cancellationToken: TestCancellationToken);
        Log.SetLogLevel<DailyLogEventRepository>(LogLevel.Trace);

        Assert.Equal(COUNT, await _dailyRepository.IncrementValueAsync(Array.Empty<string>()));
    }

    [Fact]
    public async Task PatchAllBulkConcurrentlyAsync()
    {
        Log.SetLogLevel<DailyLogEventRepository>(LogLevel.Warning);
        const int COUNT = 1000;
        const int BATCH_SIZE = 250;
        int added = 0;
        do
        {
            await _dailyRepository.AddAsync(LogEventGenerator.GenerateLogs(BATCH_SIZE));
            added += BATCH_SIZE;
        } while (added < COUNT);
        await _client.Indices.RefreshAsync(_configuration.DailyLogEvents.Name, cancellationToken: TestCancellationToken);
        Log.SetLogLevel<DailyLogEventRepository>(LogLevel.Trace);

        var tasks = Enumerable.Range(1, 6).Select(async i =>
        {
            Assert.Equal(COUNT, await _dailyRepository.IncrementValueAsync(Array.Empty<string>(), i));
        });

        await Task.WhenAll(tasks);
        var events = await _dailyRepository.GetAllAsync();
        foreach (var ev in events.Documents)
            Assert.Equal(21, ev.Value);
    }

    [Fact]
    public async Task RemoveAsync()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Default);
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var disposables = new List<IDisposable>(2);
        var countdownEvent = new AsyncCountdownEvent(2);

        try
        {
            disposables.Add(_dailyRepository.DocumentsRemoving.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First());
                countdownEvent.Signal();
            }));
            disposables.Add(_dailyRepository.DocumentsRemoved.AddSyncHandler((o, args) =>
            {
                Assert.Equal(log, args.Documents.First());
                countdownEvent.Signal();
            }));

            await _dailyRepository.RemoveAsync(log);

            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromMilliseconds(250)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task RemoveWithTimeSeriesAsync()
    {
        var log = LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString());
        await _dailyRepository.AddAsync(log, o => o.ImmediateConsistency());

        Assert.Equal(1, await _dailyRepository.CountAsync());

        await _dailyRepository.RemoveAsync(log, o => o.ImmediateConsistency());
        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveWithOutOfSyncIndexAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId(yesterday).ToString(), createdUtc: yesterday), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        Assert.Equal(1, await _dailyRepository.CountAsync());

        await _dailyRepository.RemoveAsync(yesterdayLog, o => o.ImmediateConsistency());

        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public Task RemoveUnsavedDocumentAsync()
    {
        return _dailyRepository.RemoveAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: DateTime.UtcNow));
    }

    [Fact]
    public Task RemoveUnsavedDocumentsAsync()
    {
        return _dailyRepository.RemoveAsync(new List<LogEvent> {
            LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: DateTime.UtcNow),
            LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), createdUtc: DateTime.UtcNow)
        });
    }

    [Fact]
    public async Task RemoveByIdsWithCachingAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.RemoveAsync(identity.Id, o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        identity = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.Cache().ImmediateConsistency());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        await _identityRepository.RemoveAsync(identity.Id, o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveWithCachingAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate() };
        await _identityRepository.AddAsync(identities, o => o.Cache().ImmediateConsistency());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.RemoveAsync(identities.First(), o => o.ImmediateConsistency());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.RemoveAsync(identities, o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveCollectionAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate() };
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());
        await _identityRepository.RemoveAsync(identities, o => o.ImmediateConsistency());

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveCollectionWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1));
        var nowLog = LogEventGenerator.Default;

        var logs = new List<LogEvent> { yesterdayLog, nowLog };
        await _dailyRepository.AddAsync(logs, o => o.ImmediateConsistency());
        Assert.Equal(2, await _dailyRepository.CountAsync());

        await _dailyRepository.RemoveAsync(logs, o => o.ImmediateConsistency());
        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task BulkRemoveAsync_MultipleDocuments_RemovesAllAndNotifies()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(10);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        Assert.Equal(10, await _employeeRepository.CountAsync());
        _messageBus.ResetMessagesSent();

        // Act — bulk remove exercises the retry-capable path
        await _employeeRepository.RemoveAsync(employees, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(0, await _employeeRepository.CountAsync());
        Assert.True(_messageBus.MessagesSent > 0);
    }

    [Fact]
    public async Task RemoveCollectionWithCachingAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate() };
        await _identityRepository.AddAsync(identities, o => o.Cache().ImmediateConsistency());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.RemoveAsync(identities, o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveCollectionWithOutOfSyncIndexAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId(yesterday).ToString(), createdUtc: yesterday), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        Assert.Equal(1, await _dailyRepository.CountAsync());

        await _dailyRepository.RemoveAsync(new List<LogEvent> { yesterdayLog }, o => o.ImmediateConsistency());

        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveAsync_WithMissingTimeSeriesDocument_RemovesFoundDocuments()
    {
        // Arrange
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());

        // Act
        await _dailyRepository.RemoveAsync(new Ids(log.Id, ObjectId.GenerateNewId().ToString()), o => o.ImmediateConsistency());

        // Assert
        Assert.Null(await _dailyRepository.GetByIdAsync(log.Id));
    }

    [Fact]
    public async Task RemoveAllAsync()
    {
        await _identityRepository.RemoveAllAsync();

        var identities = new List<Identity> { IdentityGenerator.Default };
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        var disposables = new List<IDisposable>(2);
        var countdownEvent = new AsyncCountdownEvent(2);

        try
        {
            disposables.Add(_identityRepository.DocumentsRemoving.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal();
            }));
            disposables.Add(_identityRepository.DocumentsRemoved.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal();
            }));

            await _identityRepository.RemoveAllAsync(o => o.ImmediateConsistency());
            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromMilliseconds(250)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveAllWithBatchingAsync()
    {
        const int COUNT = 1000;
        Log.SetLogLevel<IdentityRepository>(LogLevel.Information);
        await _identityRepository.AddAsync(IdentityGenerator.GenerateIdentities(COUNT), o => o.ImmediateConsistency());
        Log.SetLogLevel<IdentityRepository>(LogLevel.Trace);

        var disposables = new List<IDisposable>(2);
        var countdownEvent = new AsyncCountdownEvent(COUNT * 2);

        try
        {
            disposables.Add(_identityRepository.DocumentsRemoving.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal(args.Documents.Count);
            }));
            disposables.Add(_identityRepository.DocumentsRemoved.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal(args.Documents.Count);
            }));

            var sw = Stopwatch.StartNew();
            Assert.Equal(COUNT, await _identityRepository.RemoveAllAsync(o => o.ImmediateConsistency()));
            sw.Stop();
            _logger.LogInformation($"Deleted {COUNT} documents in {sw.ElapsedMilliseconds}ms");

            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromMilliseconds(250)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);
            Assert.Equal(0, await _identityRepository.CountAsync());
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task RemoveAllWithDeleteByQueryAsync()
    {
        const int COUNT = 10000;
        Log.SetLogLevel<IdentityWithNoCachingRepository>(LogLevel.Information);
        await _identityRepositoryWithNoCaching.AddAsync(IdentityGenerator.GenerateIdentities(COUNT), o => o.ImmediateConsistency());
        Log.SetLogLevel<IdentityWithNoCachingRepository>(LogLevel.Trace);

        var disposables = new List<IDisposable>(2);
        var countdownEvent = new AsyncCountdownEvent(20);

        try
        {
            disposables.Add(_identityRepositoryWithNoCaching.DocumentsRemoving.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal();
            }));
            disposables.Add(_identityRepositoryWithNoCaching.DocumentsRemoved.AddSyncHandler((o, args) =>
            {
                countdownEvent.Signal();
            }));

            var sw = Stopwatch.StartNew();
            Assert.Equal(COUNT, await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency(true)));
            sw.Stop();
            _logger.LogInformation($"Deleted {COUNT} documents in {sw.ElapsedMilliseconds}ms");

            await countdownEvent.WaitAsync(new CancellationTokenSource(TimeSpan.FromSeconds(10)).Token);
            Assert.Equal(0, countdownEvent.CurrentCount);

            Assert.Equal(0, await _identityRepositoryWithNoCaching.CountAsync());
        }
        finally
        {
            foreach (var disposable in disposables)
                disposable.Dispose();

            disposables.Clear();
        }
    }

    [Fact]
    public async Task RemoveAllWithCachingAsync()
    {
        var identities = new List<Identity> { IdentityGenerator.Default, IdentityGenerator.Generate() };
        await _identityRepository.AddAsync(identities, o => o.Cache().ImmediateConsistency());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.RemoveAllAsync(o => o.ImmediateConsistency());
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(0, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task RemoveAllWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = LogEventGenerator.Generate(ObjectId.GenerateNewId(utcNow.AddDays(-1)).ToString(), createdUtc: utcNow.AddDays(-1));
        var nowLog = LogEventGenerator.Default;

        var logs = new List<LogEvent> { yesterdayLog, nowLog };
        await _dailyRepository.AddAsync(logs, o => o.ImmediateConsistency());
        Assert.Equal(2, await _dailyRepository.CountAsync());

        await _dailyRepository.RemoveAllAsync(o => o.ImmediateConsistency());
        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithActionPatch_PatchesAllDocuments()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        string[] ids = employees.Select(e => e.Id).ToArray();

        // Act
        await _employeeRepository.PatchAsync(ids, new ActionPatch<Employee>(e => e.CompanyName = "ActionPatched"), o => o.ImmediateConsistency());

        // Assert
        await Task.WhenAll(ids.Select(async id =>
        {
            var emp = await _employeeRepository.GetByIdAsync(id);
            Assert.NotNull(emp);
            Assert.Equal("ActionPatched", emp.CompanyName);
        }));
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithSomeNotFound_ReportsPartialFailure()
    {
        // Arrange
        var emp1 = EmployeeGenerator.Generate();
        var emp2 = EmployeeGenerator.Generate();
        await _employeeRepository.AddAsync(new List<Employee> { emp1, emp2 }, o => o.ImmediateConsistency());
        string[] ids = { emp1.Id, emp2.Id, "nonexistent-id-12345" };

        // Act & Assert
        await Assert.ThrowsAnyAsync<DocumentException>(async () =>
            await _employeeRepository.PatchAsync(ids, new ScriptPatch("ctx._source.yearsEmployed += 1;"), o => o.ImmediateConsistency()));
    }

    [Fact]
    public async Task AddAsync_DuplicateInCollection_CachesSuccessAndPreservesExistingCache()
    {
        // Arrange
        var emp1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.Cache().ImmediateConsistency());
        Assert.NotNull(emp1.Id);
        Assert.Equal(1, _cache.Count);

        var identities = new List<Identity>
        {
            IdentityGenerator.Default,
            IdentityGenerator.Generate()
        };

        // Act
        await Assert.ThrowsAsync<DuplicateDocumentException>(async () =>
            await _identityRepository.AddAsync(identities, o => o.Cache().ImmediateConsistency()));

        // Assert
        Assert.Equal(2, await _identityRepository.CountAsync());

        var cached = await _identityRepository.GetByIdAsync(emp1.Id, o => o.Cache());
        Assert.NotNull(cached);
        Assert.Equal(emp1.Id, cached.Id);
    }

    [Fact]
    public async Task AddAsync_DuplicateDocument_DoesNotRetryBeforeThrowing()
    {
        // Arrange
        await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var sw = Stopwatch.StartNew();
        await Assert.ThrowsAsync<DuplicateDocumentException>(async () =>
            await _identityRepository.AddAsync(IdentityGenerator.Default));
        sw.Stop();

        // Assert
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"Duplicate add took {sw.Elapsed}, suggesting it was retried");
    }

    [Fact]
    public async Task RemoveAsync_WithSomeNonExistentIds_HandlesGracefully()
    {
        // Arrange
        var emp1 = EmployeeGenerator.Generate();
        var emp2 = EmployeeGenerator.Generate();
        await _employeeRepository.AddAsync(new List<Employee> { emp1, emp2 }, o => o.ImmediateConsistency());

        // Act
        await _employeeRepository.RemoveAsync(emp1, o => o.ImmediateConsistency());
        Assert.Equal(1, await _employeeRepository.CountAsync());

        await _employeeRepository.RemoveAsync(new Ids(emp1.Id, emp2.Id), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(0, await _employeeRepository.CountAsync());
    }

    [Fact]
    public async Task PatchAsync_ScriptWithChange_ReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        Assert.True(modified);
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Changed", employee.Name);
    }

    [Fact]
    public async Task PatchAsync_ScriptWithExplicitNoop_ReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id,
            new ScriptPatch("ctx.op = 'none';"));

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAsync_PartialWithChange_ReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { name = "Changed" }));

        // Assert
        Assert.True(modified);
        employee = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(employee);
        Assert.Equal("Changed", employee.Name);
    }

    [Fact]
    public async Task PatchAsync_JsonPatchWithChange_ReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Changed" });

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(patch));

        // Assert
        Assert.True(modified);
    }

    [Fact]
    public async Task PatchAsync_JsonPatchWithEmptyOperations_ReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new JsonPatch(new PatchDocument()));

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithChange_ReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Changed"));

        // Assert
        Assert.True(modified);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithEmptyActions_ReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>());

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithNoChanges_ReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act — action returns false to signal no modification
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => false));

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithSameValue_ReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Alice"), o => o.ImmediateConsistency());

        // Act — conditionally returns false when value is already correct
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e =>
        {
            if (String.Equals(e.Name, "Alice", StringComparison.Ordinal))
                return false;

            e.Name = "Alice";
            return true;
        }));

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithScript_ReturnsModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeBob = EmployeeGenerator.Generate(name: "Bob", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeBob }, o => o.ImmediateConsistency());

        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeBob.Id),
            new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        Assert.Equal(2, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithScriptNoop_ExcludesNoopsFromCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeTarget = EmployeeGenerator.Generate(name: "Target", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeTarget }, o => o.ImmediateConsistency());

        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeTarget.Id),
            new ScriptPatch("if (ctx._source.name == params.target) { ctx.op = 'none'; } else { ctx._source.name = params.target; }")
            { Params = new Dictionary<string, object> { ["target"] = "Target" } });

        // Assert
        Assert.Equal(1, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_EmptyIds_ReturnsZero()
    {
        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(Array.Empty<string>()),
            new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        Assert.Equal(0, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithPartialPatch_ReturnsModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeBob = EmployeeGenerator.Generate(name: "Bob", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeBob }, o => o.ImmediateConsistency());

        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeBob.Id),
            new PartialPatch(new { name = "Changed" }));

        // Assert
        Assert.Equal(2, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_SingleIdViaIds_ReturnsDelegatedResult()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employee.Id),
            new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        Assert.Equal(1, modifiedCount);
    }

    [Fact]
    public Task PatchAsync_NonExistentId_ThrowsDocumentNotFoundException()
    {
        // Act & Assert
        return Assert.ThrowsAsync<DocumentNotFoundException>(async () =>
            await _employeeRepository.PatchAsync("nonexistent-id-12345",
                new ScriptPatch("ctx._source.name = 'Changed';")));
    }

    [Fact]
    public async Task PatchAsync_ActionPatchNoop_DoesNotReindexDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var original = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(original);
        string originalVersion = original.Version;

        // Act — noop action should NOT write to Elasticsearch
        bool modified = await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => false));

        // Assert
        Assert.False(modified);
        var after = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(after);
        Assert.Equal(originalVersion, after.Version);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithActionPatchNoop_ReturnsZero()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeBob = EmployeeGenerator.Generate(name: "Bob", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeBob }, o => o.ImmediateConsistency());

        // Act — both actions return false (noop)
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeBob.Id),
            new ActionPatch<Employee>(e => false));

        // Assert
        Assert.Equal(0, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithActionPatchMixed_ReturnsOnlyModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeTarget = EmployeeGenerator.Generate(name: "Target", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeTarget }, o => o.ImmediateConsistency());

        // Act — only the non-Target employee should be modified
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeTarget.Id),
            new ActionPatch<Employee>(e =>
            {
                if (String.Equals(e.Name, "Target", StringComparison.Ordinal))
                    return false;

                e.Name = "Target";
                return true;
            }));

        // Assert
        Assert.Equal(1, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithMultipleActions_AnyTrueReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act — first action returns false, second returns true
        var patch = new ActionPatch<Employee>(e => false);
        patch.Actions.Add(e =>
        {
            e.Name = "Changed";
            return true;
        });
        bool modified = await _employeeRepository.PatchAsync(employee.Id, patch);

        // Assert
        Assert.True(modified);
        var after = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(after);
        Assert.Equal("Changed", after.Name);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithMultipleActions_AllFalseReturnsFalse()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var patch = new ActionPatch<Employee>(e => false);
        patch.Actions.Add(e => false);
        bool modified = await _employeeRepository.PatchAsync(employee.Id, patch);

        // Assert
        Assert.False(modified);
    }

    [Fact]
    public async Task PatchAllAsync_ActionPatchNoop_ReturnsZero()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeBob = EmployeeGenerator.Generate(name: "Bob", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeBob }, o => o.ImmediateConsistency());

        // Act
        long modifiedCount = await _employeeRepository.PatchAllAsync(
            q => q.Age(25).Age(30),
            new ActionPatch<Employee>(e => false),
            o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(0, modifiedCount);
    }

    [Fact]
    public async Task PatchAllAsync_ActionPatchMixed_ReturnsOnlyModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeTarget = EmployeeGenerator.Generate(name: "Target", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeTarget }, o => o.ImmediateConsistency());

        // Act — only Alice should be modified
        long modifiedCount = await _employeeRepository.PatchAllAsync(
            q => q.Age(25).Age(30),
            new ActionPatch<Employee>(e =>
            {
                if (String.Equals(e.Name, "Target", StringComparison.Ordinal))
                    return false;

                e.Name = "Target";
                return true;
            }),
            o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchProducesInvalidDocument_ThrowsWithoutWritingOrRetrying()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Alice"));

        // A policy the application supplies replaces the repository's own, so it knows nothing about validation.
        var policyProvider = new ResiliencePolicyProvider().WithPolicy<ValidatingEmployeeRepository>(p => p.WithMaxAttempts(3).WithDelay(TimeSpan.Zero));
        using var cache = new InMemoryCacheClient(new InMemoryCacheClientOptions { ResiliencePolicyProvider = policyProvider, LoggerFactory = Log });
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, cache, _messageBus, Log);

        int validations = 0;
        var repository = new ValidatingEmployeeRepository(configuration, e =>
        {
            validations++;
            throw new DocumentValidationException($"{e.Name} is not valid");
        });

        // Act
        var exception = await Assert.ThrowsAsync<DocumentValidationException>(() =>
            repository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Invalid")));

        // Assert
        Assert.Equal("Invalid is not valid", exception.Message);
        Assert.Equal(1, validations);
        var stored = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.Equal("Alice", stored?.Name);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithVersionConflict_ValidatesEachWriteAttempt()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Alice", companyName: "Original"));
        var validatedCompanies = new List<string?>();
        var repository = new ValidatingEmployeeRepository(_configuration, async e =>
        {
            validatedCompanies.Add(e.CompanyName);
            if (validatedCompanies.Count is 1)
                await _employeeRepository.PatchAsync(e.Id, new PartialPatch(new { companyName = "Concurrent" }));
        });

        // Act
        bool modified = await repository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Patched"));

        // Assert
        Assert.True(modified);
        Assert.Equal(["Original", "Concurrent"], validatedCompanies);
        var stored = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache(false));
        Assert.Equal("Patched", stored?.Name);
        Assert.Equal("Concurrent", stored?.CompanyName);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchNoopOrSkipValidation_DoesNotValidate()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(2);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var ids = new Ids(employees.Select(e => e.Id));
        var repository = new ValidatingEmployeeRepository(_configuration, _ => throw new DocumentValidationException("Validation should not run"));
        var noop = new ActionPatch<Employee>(_ => false);
        var rename = new ActionPatch<Employee>(e => e.Name = "Renamed");

        // Act & Assert
        Assert.False(await repository.PatchAsync(ids[0], noop));
        Assert.Equal(0, await repository.PatchAsync(ids, noop));
        Assert.True(await repository.PatchAsync(ids[0], rename, o => o.SkipValidation().ImmediateConsistency()));
        Assert.Equal(2, await repository.PatchAsync(ids, rename, o => o.SkipValidation()));
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithOneInvalidActionPatchResult_WritesNothingFromBatch()
    {
        // Arrange
        var employees = new List<Employee>
        {
            EmployeeGenerator.Generate(name: "Alice"),
            EmployeeGenerator.Generate(name: "Bob"),
            EmployeeGenerator.Generate(name: "Unmodified")
        };
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        var ids = new Ids(employees.Select(e => e.Id));

        var validated = new List<string?>();
        var repository = new ValidatingEmployeeRepository(_configuration, e =>
        {
            validated.Add(e.Name);
            return validated.Count is 2 ? throw new DocumentValidationException($"{e.Name} is not valid") : Task.CompletedTask;
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() => repository.PatchAsync(ids, new ActionPatch<Employee>(e =>
        {
            if (e.Name is "Unmodified")
                return false;

            e.Name += " patched";
            return true;
        })));

        // Assert
        Assert.Equal(["Alice patched", "Bob patched"], validated.Order());
        Assert.Equal(0, repository.QueryCacheInvalidationCount);
        var stored = await _employeeRepository.GetByIdsAsync(ids, o => o.Cache(false));
        Assert.Equal(["Alice", "Bob", "Unmodified"], stored.Select(e => e.Name).Order());
    }

    [Fact]
    public async Task PatchAllAsync_ActionPatchInvalidAfterVersionConflict_InvalidatesAndNotifiesWrittenDocuments()
    {
        // Arrange
        var alice = EmployeeGenerator.Generate(name: "Alice", companyName: "Original");
        var bob = EmployeeGenerator.Generate(name: "Bob", companyName: "Original");
        await _employeeRepository.AddAsync(new List<Employee> { alice, bob }, o => o.Cache().ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        int bobValidations = 0;
        var repository = new ValidatingEmployeeRepository(_configuration, async e =>
        {
            if (e.Name is not "Bob")
                return;

            if (++bobValidations is 2)
                throw new DocumentValidationException("Bob became invalid");

            // Conflict with the bulk request that is about to write Alice and Bob
            await _employeeRepository.PatchAsync(bob.Id, new PartialPatch(new { companyName = "Concurrent" }), o => o.Notifications(false));
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() =>
            repository.PatchAllAsync(q => q, new ActionPatch<Employee>(e => e.CompanyName = "Patched")));

        // Assert
        Assert.Equal(2, bobValidations);
        Assert.Equal(1, _messageBus.MessagesSent);
        Assert.Equal("Patched", (await _employeeRepository.GetByIdAsync(alice.Id, o => o.Cache()))?.CompanyName);
        Assert.Equal("Concurrent", (await _employeeRepository.GetByIdAsync(bob.Id, o => o.Cache()))?.CompanyName);
    }

    [Fact]
    public async Task PatchAllAsync_JsonPatchRetryFailsAfterVersionConflict_InvalidatesAndNotifiesWrittenDocuments()
    {
        // Arrange
        var alice = EmployeeGenerator.Generate(name: "Alice", companyName: "Original");
        var bob = EmployeeGenerator.Generate(name: "Bob", companyName: "Original");
        var carol = EmployeeGenerator.Generate(name: "Carol", companyName: "Original");
        await _employeeRepository.AddAsync(new List<Employee> { alice, bob, carol }, o => o.Cache().ImmediateConsistency());

        // Hide the next two writes from search, so the bulk request conflicts on Bob and Carol
        await _client.Indices.PutSettingsAsync(_configuration.Employees.Name, s => s.Settings(i => i.RefreshInterval(Elastic.Clients.Elasticsearch.Duration.MinusOne)), TestCancellationToken);
        await _employeeRepository.PatchAsync(bob.Id, new PartialPatch(new { age = 50 }));
        await _employeeRepository.RemoveAsync(carol.Id);
        _messageBus.ResetMessagesSent();

        var updatedIds = new List<string>();
        var patch = new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "companyName", Value = "Patched" }));

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(() =>
            _employeeRepository.PatchAllAsync(q => q.SortAscending(e => e.Name), patch, o => o.UpdateCallback(updatedIds.AddRange)));

        // Assert
        Assert.Equal([alice.Id, bob.Id], updatedIds);
        Assert.Equal(2, _messageBus.MessagesSent);
        Assert.Equal("Patched", (await _employeeRepository.GetByIdAsync(alice.Id, o => o.Cache()))?.CompanyName);
    }

    [Fact]
    public async Task PatchAllAsync_ActionPatchInvalidInLaterBatch_CompletesEarlierBatches()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(3), o => o.ImmediateConsistency());
        int validations = 0;
        var repository = new ValidatingEmployeeRepository(_configuration, _ =>
            ++validations is 2 ? throw new DocumentValidationException("Invalid") : Task.CompletedTask);
        int documentsChanged = 0;
        using var handler = repository.DocumentsChanged.AddSyncHandler((_, _) =>
        {
            documentsChanged++;
            throw new InvalidOperationException("A failing subscriber must not hide the validation failure");
        });

        // Act
        await Assert.ThrowsAsync<DocumentValidationException>(() =>
            repository.PatchAllAsync(q => q, new ActionPatch<Employee>(e => e.CompanyName = "Patched"), o => o.PageLimit(1)));

        // Assert
        Assert.Equal(1, repository.QueryCacheInvalidationCount);
        Assert.Equal(1, documentsChanged);
        var stored = await _employeeRepository.GetAllAsync(o => o.ImmediateConsistency());
        Assert.Single(stored.Documents, e => e.CompanyName is "Patched");
    }

    [Fact]
    public async Task PatchAllAsync_ScriptFailsInLaterBatch_NotifiesEarlierBatches()
    {
        // Arrange: update by query runs the script on 1,000 documents at a time
        var identities = IdentityGenerator.GenerateIdentities(1001);
        await _identityRepositoryWithNoCaching.AddAsync(identities, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();
        var patch = new ScriptPatch("""
            if (ctx._id == params.id)
                throw new IllegalArgumentException('Invalid');
            ctx._source.name = 'Patched';
            """)
        {
            Params = new Dictionary<string, object> { ["id"] = identities[^1].Id }
        };

        // Act
        await Assert.ThrowsAsync<DocumentException>(() => _identityRepositoryWithNoCaching.PatchAllAsync(q => q, patch));

        // Assert
        Assert.Equal(1, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAllAsync_ScriptNoop_ReturnsOnlyModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeTarget = EmployeeGenerator.Generate(name: "Target", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeTarget }, o => o.ImmediateConsistency());

        // Act — only Alice should be modified
        long modifiedCount = await _employeeRepository.PatchAllAsync(
            q => q.Age(25).Age(30),
            new ScriptPatch("""
                if (ctx._source.name == params.target) {
                    ctx.op = 'none';
                } else {
                    ctx._source.name = params.target;
                }
                """)
            { Params = new Dictionary<string, object> { ["target"] = "Target" } },
            o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_MultipleIdsWithJsonPatch_ReturnsModifiedCount()
    {
        // Arrange
        var employeeAlice = EmployeeGenerator.Generate(name: "Alice", age: 25);
        var employeeBob = EmployeeGenerator.Generate(name: "Bob", age: 30);
        await _employeeRepository.AddAsync(new List<Employee> { employeeAlice, employeeBob }, o => o.ImmediateConsistency());
        var patch = new PatchDocument(new ReplaceOperation { Path = "name", Value = "Changed" });

        // Act
        long modifiedCount = await _employeeRepository.PatchAsync(
            new Ids(employeeAlice.Id, employeeBob.Id),
            new JsonPatch(patch));

        // Assert
        Assert.Equal(2, modifiedCount);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchWithParamsConstructor_ReturnsTrue()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        bool modified = await _employeeRepository.PatchAsync(employee.Id,
            new ActionPatch<Employee>(
                e => e.Name = "Changed",
                e => e.Age = 99));

        // Assert
        Assert.True(modified);
        var after = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(after);
        Assert.Equal("Changed", after.Name);
        Assert.Equal(99, after.Age);
    }

    [Fact]
    public async Task PatchAsync_ScriptPatch_SendsEntityChangedNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var countdownEvent = new AsyncCountdownEvent(1);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(employee.Id, msg.Id);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAsync_ScriptPatch_FiresDocumentsChangedEvent()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        var countdownEvent = new AsyncCountdownEvent(1);
        using var _ = _employeeRepository.DocumentsChanged.AddSyncHandler((o, args) =>
        {
            Assert.Equal(ChangeType.Saved, args.ChangeType);
            Assert.Empty(args.Documents);
            countdownEvent.Signal();
        });

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAsync_PartialPatch_SendsEntityChangedNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var countdownEvent = new AsyncCountdownEvent(1);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(employee.Id, msg.Id);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new PartialPatch(new { name = "Changed" }));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAsync_ActionPatch_SendsEntityChangedNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var countdownEvent = new AsyncCountdownEvent(1);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(employee.Id, msg.Id);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Changed"));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAsync_ActionPatch_FiresDocumentsChangedWithDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        var countdownEvent = new AsyncCountdownEvent(1);
        using var _ = _employeeRepository.DocumentsChanged.AddSyncHandler((o, args) =>
        {
            Assert.Equal(ChangeType.Saved, args.ChangeType);
            Assert.Single(args.Documents);
            Assert.Equal(employee.Id, args.Documents.First().Value.Id);
            countdownEvent.Signal();
        });

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => e.Name = "Changed"));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAsync_ScriptNoOp_DoesNotSendNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx.op = 'none';"));

        // Assert — publish is awaited inside PatchAsync, so no delay needed
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAsync_ActionPatchNoOp_DoesNotSendNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ActionPatch<Employee>(e => false));

        // Assert — publish is awaited inside PatchAsync, so no delay needed
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAsync_NotificationsSuppressed_DoesNotSendNotification()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act
        await _employeeRepository.PatchAsync(employee.Id, new ScriptPatch("ctx._source.name = 'Changed';"), o => o.Notifications(false));

        // Assert — publish is awaited inside PatchAsync, so no delay needed
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAllAsync_FilterQuery_SendsPerIdNotification()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var receivedIds = new System.Collections.Concurrent.ConcurrentBag<string>();
        var countdownEvent = new AsyncCountdownEvent(3);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            Assert.NotNull(msg.Id);
            receivedIds.Add(msg.Id);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ScriptPatch("ctx._source.name = 'Changed';"),
            o => o.ImmediateConsistency());

        // Assert — per-ID notifications sent for each modified document
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
        Assert.Equal(3, receivedIds.Count);
        foreach (var emp in employees)
            Assert.Contains(emp.Id, receivedIds);
    }

    [Fact]
    public async Task PatchAllAsync_FilterQuery_FiresDocumentsChangedEvent()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(3), o => o.ImmediateConsistency());

        var countdownEvent = new AsyncCountdownEvent(1);
        using var _ = _employeeRepository.DocumentsChanged.AddSyncHandler((o, args) =>
        {
            Assert.Equal(ChangeType.Saved, args.ChangeType);
            Assert.Empty(args.Documents);
            countdownEvent.Signal();
        });

        // Act
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ScriptPatch("ctx._source.name = 'Changed';"),
            o => o.ImmediateConsistency());

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
    }

    [Fact]
    public async Task PatchAllAsync_NotificationsSuppressed_DoesNotSendNotification()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(3), o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ScriptPatch("ctx._source.name = 'Changed';"),
            o => o.ImmediateConsistency().Notifications(false));

        // Assert — publish is awaited inside PatchAllAsync, so no delay needed
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAsync_MultipleIds_SendsPerIdNotification()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var receivedIds = new System.Collections.Concurrent.ConcurrentBag<string>();
        var countdownEvent = new AsyncCountdownEvent(3);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            receivedIds.Add(msg.Id!);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        var ids = new Ids(employees.Select(e => (Id)e.Id));
        await _employeeRepository.PatchAsync(ids, new ScriptPatch("ctx._source.name = 'Changed';"));

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
        Assert.Equal(3, receivedIds.Count);
        foreach (var emp in employees)
            Assert.Contains(emp.Id, receivedIds);
    }

    [Fact]
    public async Task PatchAllAsync_ExplicitIds_SendsPerIdNotification()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var receivedIds = new System.Collections.Concurrent.ConcurrentBag<string>();
        var countdownEvent = new AsyncCountdownEvent(3);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            receivedIds.Add(msg.Id!);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act
        await _employeeRepository.PatchAllAsync(
            q => q.Id(employees.Select(e => e.Id).ToArray()),
            new ScriptPatch("ctx._source.name = 'Changed';"),
            o => o.ImmediateConsistency());

        // Assert
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
        Assert.Equal(3, receivedIds.Count);
        foreach (var emp in employees)
            Assert.Contains(emp.Id, receivedIds);
    }

    [Fact]
    public async Task PatchAllAsync_ScriptNoOp_DoesNotSendNotification()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act — noop script that doesn't modify anything
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ScriptPatch("ctx.op = 'none';"),
            o => o.ImmediateConsistency());

        // Assert — no documents were modified, so no notifications should be sent
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAllAsync_ActionPatchNoOp_DoesNotSendNotification()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(3);
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        // Act — action that returns false (no modification)
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ActionPatch<Employee>(e => false),
            o => o.ImmediateConsistency());

        // Assert — no documents were modified, so no notifications should be sent
        Assert.Equal(0, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task PatchAllAsync_PartialModification_NotifiesOnlyModifiedDocs()
    {
        // Arrange
        var employees = EmployeeGenerator.GenerateEmployees(5);
        employees[0].Name = "AlreadyPatched";
        employees[1].Name = "AlreadyPatched";
        await _employeeRepository.AddAsync(employees, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        var receivedIds = new System.Collections.Concurrent.ConcurrentBag<string>();
        var countdownEvent = new AsyncCountdownEvent(3);
        await _messageBus.SubscribeAsync<EntityChanged>((msg, ct) =>
        {
            Assert.Equal(nameof(Employee), msg.Type);
            Assert.Equal(ChangeType.Saved, msg.ChangeType);
            if (msg.Id is not null)
                receivedIds.Add(msg.Id);
            countdownEvent.Signal();
            return Task.CompletedTask;
        }, TestCancellationToken);

        // Act — ActionPatch only returns true (modified) when name is different
        await _employeeRepository.PatchAllAsync(
            q => q,
            new ActionPatch<Employee>(e =>
            {
                if (e.Name == "AlreadyPatched")
                    return false;
                e.Name = "AlreadyPatched";
                return true;
            }),
            o => o.ImmediateConsistency());

        // Assert — only 3 documents were actually modified
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await countdownEvent.WaitAsync(cts.Token);
        Assert.Equal(0, countdownEvent.CurrentCount);
        Assert.Equal(3, receivedIds.Count);
        Assert.DoesNotContain(employees[0].Id, receivedIds);
        Assert.DoesNotContain(employees[1].Id, receivedIds);
    }

    [Fact]
    public async Task FindAsync_WithEventualConsistency_MayNotReflectRecentWrites()
    {
        // Arrange
        var identity = IdentityGenerator.Default;
        await _identityRepository.AddAsync(identity, o => o.Consistency(Consistency.Eventual));

        // Act
        var results = await _identityRepository.FindAsync(q => q, o => o.Consistency(Consistency.Eventual));

        // Assert
        Assert.True(results.Total is 0 or 1);
    }

    [Fact]
    public async Task FindAsync_WithImmediateConsistency_ReflectsRecentWrites()
    {
        // Arrange
        var identity = IdentityGenerator.Default;
        await _identityRepository.AddAsync(identity, o => o.Consistency(Consistency.Eventual));

        // Act
        var results = await _identityRepository.FindAsync(q => q, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, results.Total);
    }

    [Fact]
    public async Task FindAsync_WithSearchAfterPaging_ReturnsAllPages()
    {
        // Arrange
        var identities = IdentityGenerator.GenerateIdentities(5);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        // Act
        var results = await _identityRepository.FindAsync(q => q, o => o.PageLimit(2).ImmediateConsistency());

        // Assert
        Assert.Equal(5, results.Total);
        Assert.Equal(2, results.Documents.Count);
        Assert.True(results.HasMore);

        Assert.True(await results.NextPageAsync());
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(2, results.Page);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.False(results.HasMore);
    }

    [Fact]
    public async Task FindAsync_WithWaitConsistency_ReflectsRecentWrites()
    {
        // Arrange
        var identity = IdentityGenerator.Default;
        await _identityRepository.AddAsync(identity, o => o.Consistency(Consistency.Eventual));

        // Act
        var results = await _identityRepository.FindAsync(q => q, o => o.ImmediateConsistency(shouldWait: true));

        // Assert
        Assert.Equal(1, results.Total);
    }

    [Fact]
    public async Task GetByIdsAsync_WithMultipleIndexes_PropagatesConsistency()
    {
        // Arrange — DailyLogEventRepository uses HasMultipleIndexes, triggering the FindAsync fallback
        var log = LogEventGenerator.Generate();
        await _dailyRepository.AddAsync(log, o => o.Consistency(Consistency.Eventual));

        // Act — ImmediateConsistency should propagate to the fallback FindAsync path
        var results = await _dailyRepository.GetByIdsAsync(new[] { log.Id }, o => o.ImmediateConsistency());

        // Assert
        Assert.Single(results);
        Assert.Equal(log.Id, results.First().Id);
    }

    [Fact]
    public async Task PatchAllAsync_WithExplicitEventualConsistency_OverridesDefaultConsistency()
    {
        // Arrange
        var repository = new IdentityWithImmediateConsistencyRepository(_configuration);
        var identities = IdentityGenerator.GenerateIdentities(3);
        await repository.AddAsync(identities, o => o.ImmediateConsistency());

        // Act — explicit Eventual overrides the repository's DefaultConsistency = Immediate
        long modified = await repository.PatchAllAsync(q => q, new ActionPatch<Identity>(_ => { }),
            o => o.Consistency(Consistency.Eventual));

        // Assert
        Assert.Equal(3, modified);
    }

    [Fact]
    public async Task PatchAllAsync_WithImmediateDefaultConsistency_CompletesSuccessfully()
    {
        // Arrange
        var repository = new IdentityWithImmediateConsistencyRepository(_configuration);
        var identities = IdentityGenerator.GenerateIdentities(5);
        await repository.AddAsync(identities, o => o.ImmediateConsistency());
        Assert.Equal(5, await repository.CountAsync());

        // Act — ActionPatch(Action<T>) always reports modified; body is irrelevant
        await repository.PatchAllAsync(q => q, new ActionPatch<Identity>(_ => { }));

        // Assert
        var results = await repository.FindAsync(q => q);
        Assert.Equal(5, results.Total);
        foreach (var hit in results.Hits)
            Assert.NotNull(hit.Document);
    }

    [Fact]
    public async Task RemoveAllAsync_BatchProcess_FinalRefreshRespectsDefaultConsistency()
    {
        // Arrange
        var repository = new IdentityWithImmediateConsistencyRepository(_configuration);
        await repository.AddAsync(IdentityGenerator.GenerateIdentities(5), o => o.ImmediateConsistency());
        Assert.Equal(5, await repository.CountAsync(o => o.ImmediateConsistency()));

        // Act
        await repository.RemoveAllAsync();

        // Assert
        var count = await repository.CountAsync();
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task RemoveAllAsync_WithExplicitEventualConsistency_OverridesDefaultConsistency()
    {
        // Arrange
        var repository = new IdentityWithImmediateConsistencyRepository(_configuration);
        await repository.AddAsync(IdentityGenerator.GenerateIdentities(3), o => o.ImmediateConsistency());
        Assert.Equal(3, await repository.CountAsync(o => o.ImmediateConsistency()));

        // Act — explicit Eventual overrides the repository's DefaultConsistency = Immediate
        await repository.RemoveAllAsync(q => q, o => o.Consistency(Consistency.Eventual));

        // Assert — verify all documents were removed (use ImmediateConsistency to force visibility)
        var count = await repository.CountAsync(o => o.ImmediateConsistency());
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task RemoveAllAsync_DeleteByQuery_AccumulatesDeletedCountAcrossConflictRetries()
    {
        // Arrange
        const int COUNT = 1000;
        var identities = IdentityGenerator.GenerateIdentities(COUNT);
        await _identityRepositoryWithNoCaching.AddAsync(identities, o => o.ImmediateConsistency());
        Assert.Equal(COUNT, await _identityRepositoryWithNoCaching.CountAsync());

        // Concurrently patch a subset to bump their versions while the delete is running, forcing
        // delete-by-query version conflicts on early passes. Patching (unlike SaveAsync) never resurrects
        // a deleted document — it throws DocumentNotFoundException — so the writer stops naturally and the
        // total deleted converges on COUNT.
        using var writerCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var subset = identities.Take(50).Select(i => i.Id).ToArray();
        var writer = StartConflictWriterAsync(subset, writerCancellation.Token);

        // Act — the retry loop accumulates the deleted count across all passes.
        long deleted = await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency());

        await StopWriterAsync(writerCancellation, writer);

        // Assert — every seeded document is deleted exactly once and the returned count is the cumulative total.
        Assert.Equal(COUNT, deleted);
        Assert.Equal(0, await _identityRepositoryWithNoCaching.CountAsync());
    }

    [Fact]
    public async Task RemoveAllAsync_DeleteByQuery_FiresNotificationsOnceAfterAllRetries()
    {
        // Arrange
        const int COUNT = 500;
        var identities = IdentityGenerator.GenerateIdentities(COUNT);
        await _identityRepositoryWithNoCaching.AddAsync(identities, o => o.ImmediateConsistency());
        _messageBus.ResetMessagesSent();

        using var writerCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var subset = identities.Take(50).Select(i => i.Id).ToArray();
        var writer = StartConflictWriterAsync(subset, writerCancellation.Token);

        // Act
        await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency());

        await StopWriterAsync(writerCancellation, writer);

        // Assert — side effects fire once per call (not once per retry pass). The delete-by-query path emits
        // both a per-document removal notification (empty id set) and a query-scoped notification: two messages
        // total, regardless of how many retry passes were needed to clear conflicts.
        Assert.Equal(2, _messageBus.MessagesSent);
    }

    [Fact]
    public async Task RemoveAllAsync_DeleteByQuery_ReturnsPartialCountAndLogsWarnWhenConflictsNeverResolve()
    {
        Log.Reset();
        Log.SetLogLevel<IdentityWithNoCachingRepository>(LogLevel.Trace);

        // Arrange
        const int COUNT = 1000;
        var identities = IdentityGenerator.GenerateIdentities(COUNT);
        await _identityRepositoryWithNoCaching.AddAsync(identities, o => o.ImmediateConsistency());

        // A writer that never stops keeps bumping versions so conflicts persist across passes.
        using var writerCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var subset = identities.Take(100).Select(i => i.Id).ToArray();
        var writer = StartConflictWriterAsync(subset, writerCancellation.Token);

        // Give the writer a head start so it is actively patching documents before the delete begins,
        // guaranteeing at least one version conflict on the single pass.
        await Task.Delay(100, TestCancellationToken);

        // Act — Retry(0) means exactly one delete-by-query pass.  Any conflict that occurs triggers the warning.
        long deleted = await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency().Retry(0));

        await StopWriterAsync(writerCancellation, writer);

        // Assert — a partial (or full) count is returned without throwing, and the unresolved-conflicts warning was emitted.
        Assert.True(deleted >= 0 && deleted <= COUNT);
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains("unresolved version conflicts"));
    }

    [Fact]
    public async Task RemoveAllAsync_DeleteByQuery_RetriesUntilNoConflictsAndDeletesAllDocuments()
    {
        // Arrange
        const int COUNT = 1000;
        var identities = IdentityGenerator.GenerateIdentities(COUNT);
        await _identityRepositoryWithNoCaching.AddAsync(identities, o => o.ImmediateConsistency());
        Assert.Equal(COUNT, await _identityRepositoryWithNoCaching.CountAsync());

        using var writerCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var subset = identities.Take(50).Select(i => i.Id).ToArray();
        var writer = StartConflictWriterAsync(subset, writerCancellation.Token);

        // Act — the bounded retry loop converges once the writer can no longer bump surviving documents.
        long deleted = await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency());

        await StopWriterAsync(writerCancellation, writer);

        // Assert
        Assert.Equal(COUNT, deleted);
        Assert.Equal(0, await _identityRepositoryWithNoCaching.CountAsync());
    }

    [Fact]
    public async Task RemoveAllAsync_DeleteByQuery_SkipsRetryWhenNoVersionConflicts()
    {
        // Arrange
        const int COUNT = 100;
        await _identityRepositoryWithNoCaching.AddAsync(IdentityGenerator.GenerateIdentities(COUNT), o => o.ImmediateConsistency());
        Assert.Equal(COUNT, await _identityRepositoryWithNoCaching.CountAsync());

        // Act — no concurrent writer, so the delete completes in a single pass with no conflicts.
        long deleted = await _identityRepositoryWithNoCaching.RemoveAllAsync(o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(COUNT, deleted);
        Assert.Equal(0, await _identityRepositoryWithNoCaching.CountAsync());
    }

    private Task StartConflictWriterAsync(string[] ids, CancellationToken cancellationToken)
    {
        // Patches (rather than saves) the given documents in a tight loop to bump their versions and induce
        // delete-by-query version conflicts. Patching a document that has already been deleted throws
        // DocumentNotFoundException instead of resurrecting it, so the writer never recreates removed documents.
        return Task.Run(async () =>
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                foreach (string id in ids)
                {
                    if (cancellationToken.IsCancellationRequested)
                        return;

                    try
                    {
                        await _identityRepositoryWithNoCaching.PatchAsync(id, new ScriptPatch("ctx._source.name = ctx._id;"), o => o.Consistency(Consistency.Eventual).Notifications(false));
                    }
                    catch (DocumentNotFoundException ex)
                    {
                        Trace.WriteLine($"Ignoring {nameof(DocumentNotFoundException)} while generating delete-by-query conflicts: {ex.Message}");
                    }
                    catch (VersionConflictDocumentException ex)
                    {
                        Trace.WriteLine($"Ignoring {nameof(VersionConflictDocumentException)} while generating delete-by-query conflicts: {ex.Message}");
                    }
                }

                // Yield between passes to avoid monopolising the thread pool and to give the scheduler
                // a chance to run the delete-under-test concurrently.
                await Task.Yield();
            }
        }, cancellationToken);
    }

    private static async Task StopWriterAsync(CancellationTokenSource cancellation, Task writer)
    {
        await cancellation.CancelAsync();
        try
        {
            await writer;
        }
        catch (OperationCanceledException ex)
        {
            Trace.WriteLine($"Writer cancellation expected during teardown: {ex.Message}");
        }
    }

    private sealed class ValidatingEmployeeRepository(MyAppElasticConfiguration configuration, Func<Employee, Task> validate) : EmployeeRepository(configuration)
    {
        public int QueryCacheInvalidationCount { get; private set; }

        protected override Task ValidateAndThrowAsync(Employee document) => validate(document);

        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<Employee> query)
        {
            QueryCacheInvalidationCount++;
            return base.InvalidateCacheByQueryAsync(query);
        }
    }
}
