using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.MGet;
using Exceptionless.DateTimeExtensions;
using Foundatio.Parsers;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Utility;
using Microsoft.Extensions.Logging;
using TimeZoneConverter;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ReadOnlyRepositoryTests : ElasticRepositoryTestBase
{
    private readonly IIdentityRepository _identityRepository;
    private readonly ILogEventRepository _dailyRepository;
    private readonly IEmployeeRepository _employeeRepository;

    public ReadOnlyRepositoryTests(ITestOutputHelper output) : base(output)
    {
        _identityRepository = new IdentityRepository(_configuration);
        _dailyRepository = new DailyLogEventRepository(_configuration);
        _employeeRepository = new EmployeeRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task CanCacheFindResultAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var employees = await _employeeRepository.GetAllByAgeAsync(20);
        Assert.Single(employees.Documents);

        string json = System.Text.Json.JsonSerializer.Serialize(employees);
        var results = System.Text.Json.JsonSerializer.Deserialize<FindResults<Employee>>(json);
        Assert.NotNull(results);
        Assert.Single(results.Documents);
    }

    [Fact]
    public async Task CanCacheSaveByKeyAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency().Cache("test"));
        Assert.Equal(2, _cache.Count);

        var employeeResult1 = await _employeeRepository.FindOneAsync(new RepositoryQuery().Age(20), new CommandOptions().Cache("test"));
        Assert.NotNull(employeeResult1);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var employeeResult2 = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache("test"));
        Assert.NotNull(employeeResult2);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task CanCacheFindOneAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var employeeResult = await _employeeRepository.FindOneAsync(new RepositoryQuery().Company("123"), new CommandOptions().Cache(true).CacheKey("test"));
        Assert.Null(employeeResult.Document);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        // doc exists, but we already cached the result with this cache key
        employeeResult = await _employeeRepository.FindOneAsync(new RepositoryQuery(), new CommandOptions().Cache(true).CacheKey("test"));
        Assert.Null(employeeResult.Document);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        await _cache.RemoveAsync("Employee:test");
        Assert.Equal(0, _cache.Count);

        employeeResult = await _employeeRepository.FindOneAsync(new RepositoryQuery(), new CommandOptions().Cache(true).CacheKey("test"));
        Assert.NotNull(employeeResult.Document);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(4, _cache.Misses);

        employeeResult = await _employeeRepository.FindOneAsync(new RepositoryQuery(), new CommandOptions().Cache(true).CacheKey("test"));
        Assert.NotNull(employeeResult.Document);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(4, _cache.Misses);
    }

    [Fact]
    public async Task InvalidateCacheAsync()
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

        await _identityRepository.SaveAsync(identity, o => o.Cache());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(new List<Identity> {
            identity
        });
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.SaveAsync(new List<Identity> {
            identity
        }, o => o.Cache());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(new List<Identity> {
            identity
        });
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.SaveAsync(new List<Identity> {
            identity
        }, o => o.Cache());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(identity);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        await _identityRepository.InvalidateCacheAsync(new List<Identity> {
            identity
        });
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);
    }

    [Fact]
    public async Task InvalidateCacheWithInvalidArgumentsAsync()
    {
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await _identityRepository.InvalidateCacheAsync((Identity)null!));
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await _identityRepository.InvalidateCacheAsync((IReadOnlyCollection<Identity>)null!));
        await _identityRepository.InvalidateCacheAsync(new List<Identity>());
        await Assert.ThrowsAsync<ArgumentNullException>(async () => await _identityRepository.InvalidateCacheAsync(new List<Identity> {
            null!
        }));
    }

    [Fact]
    public async Task CountAsync()
    {
        Assert.Equal(0, await _identityRepository.CountAsync());

        var identity = IdentityGenerator.Default;
        var result = await _identityRepository.AddAsync(identity, o => o.ImmediateConsistency());
        Assert.Equal(identity, result);

        Assert.Equal(1, await _identityRepository.CountAsync());
    }

    [Fact]
    public async Task CountWithTimeSeriesAsync()
    {
        Assert.Equal(0, await _dailyRepository.CountAsync());

        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: DateTime.UtcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var nowLog = LogEventGenerator.Default;
        var result = await _dailyRepository.AddAsync(nowLog, o => o.ImmediateConsistency());
        Assert.Equal(nowLog, result);

        Assert.Equal(2, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task GetByIdAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id));
    }

    [Fact]
    public async Task GetByIdWithCacheAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        Assert.Null(await _identityRepository.GetByIdAsync("not-yet", o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Null(await _identityRepository.GetByIdAsync("not-yet", o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var newIdentity = await _identityRepository.AddAsync(IdentityGenerator.Generate("not-yet"), o => o.Cache());
        Assert.NotNull(newIdentity);
        Assert.NotNull(newIdentity.Id);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Equal(newIdentity, await _identityRepository.GetByIdAsync("not-yet", o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
    }

    [Theory]
    [InlineData("Include")]
    [InlineData("Exclude")]
    [InlineData("IncludeMask")]
    [InlineData("ExcludeMask")]
    public async Task GetByIdAsync_WithProjection_DoesNotCachePartialDocumentById(string projection)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var partial = await _employeeRepository.GetByIdAsync(employee.Id, o => projection switch
        {
            "Include" => o.Cache().Include(e => e.Name),
            "Exclude" => o.Cache().Exclude(e => e.CompanyName),
            "IncludeMask" => o.Cache().IncludeMask("name"),
            _ => o.Cache().ExcludeMask("companyName")
        });
        var full = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache());

        // Assert
        Assert.NotNull(partial);
        Assert.Equal(employee.Name, partial.Name);
        Assert.Null(partial.CompanyName);
        Assert.NotNull(full);
        Assert.Equal(employee.CompanyName, full.CompanyName);
    }

    [Fact]
    public async Task GetByIdsAsync_WithProjection_DoesNotCachePartialDocumentsById()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var partial = await _employeeRepository.GetByIdsAsync(new Ids(employee.Id), o => o.Cache().Include(e => e.Name));
        var full = await _employeeRepository.GetByIdsAsync(new Ids(employee.Id), o => o.Cache());

        // Assert
        Assert.Null(Assert.Single(partial).CompanyName);
        Assert.Equal(employee.CompanyName, Assert.Single(full).CompanyName);
    }

    [Theory]
    [InlineData("id")]
    [InlineData("ids")]
    [InlineData("find-one")]
    public async Task AddDocumentsToCacheAsync_WithProjectedRead_DoesNotCachePartialDocumentUnderOverriddenKey(string read)
    {
        // Arrange: the repository override also caches each document by email address.
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var partial = read switch
        {
            "id" => await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache().Include(e => e.EmailAddress)),
            "ids" => Assert.Single(await _employeeRepository.GetByIdsAsync(new Ids(employee.Id), o => o.Cache().Include(e => e.EmailAddress))),
            _ => (await _employeeRepository.FindOneAsync(q => q.Id(employee.Id).Include(e => e.EmailAddress), o => o.Cache("partial"))).Document
        };
        var full = await _employeeRepository.GetByEmailAddressAsync(employee.EmailAddress!);

        // Assert
        Assert.NotNull(partial);
        Assert.Equal(employee.EmailAddress, partial.EmailAddress);
        Assert.Null(partial.CompanyName);
        Assert.NotNull(full.Document);
        Assert.Equal(employee.CompanyName, full.Document.CompanyName);
    }

    [Fact]
    public async Task AddDocumentsToCacheAsync_WithProjectedOptions_DoesNotCachePartialDocumentById()
    {
        // Arrange
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        var repository = new CachingIdentityRepository(_configuration);

        // Act
        await repository.CacheAsync(identity, new CommandOptions<Identity>().Cache().IncludeMask("id"));

        // Assert
        Assert.Equal(0, _cache.Count);
    }

    private sealed class CachingIdentityRepository(MyAppElasticConfiguration configuration) : IdentityRepository(configuration)
    {
        public Task CacheAsync(Identity document, ICommandOptions options) => AddDocumentsToCacheAsync(document, options, false);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithHitsFromCacheKey_DoesNotCacheThemById(bool projected)
    {
        // Arrange: put a document under a custom key that is stale, and optionally partial, by the time it is read again.
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        var other = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(), o => o.ImmediateConsistency());
        await _employeeRepository.GetByIdsAsync(new Ids(employee.Id), o => projected ? o.Cache("custom").Include(e => e.Name) : o.Cache("custom"));
        employee.Name = "Updated";
        employee = await _employeeRepository.SaveAsync(employee);

        // Act
        var results = await _employeeRepository.GetByIdsAsync(new Ids(employee.Id, other.Id), o => o.Cache("custom"));
        var current = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache());
        var cached = await _employeeRepository.GetByIdsAsync(new Ids(employee.Id, other.Id), o => o.CacheKey("custom").ReadCache());

        // Assert: the custom key still holds the outdated document next to the new one.
        Assert.Equal(2, results.Count);
        Assert.Equal(employee, current);
        Assert.Equal(results.OrderBy(e => e.Id), cached.OrderBy(e => e.Id));
        Assert.DoesNotContain(employee, cached);
    }

    [Fact]
    public async Task GetByIdAsync_WithProjectionAndDefaultCacheKey_DoesNotCachePartialDocumentUnderThatKey()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        await _employeeRepository.GetByIdAsync(employee.Id, o => o.DefaultCacheKey("default").Cache().Include(e => e.Name));
        var full = await _employeeRepository.GetByIdAsync(employee.Id, o => o.DefaultCacheKey("default").Cache());

        // Assert
        Assert.NotNull(full);
        Assert.Equal(employee.CompanyName, full.CompanyName);
    }

    [Fact]
    public async Task GetByIdAsync_WithIncludedDefaultExclude_IsNotAnsweredByDocumentCachedWithoutIt()
    {
        // Arrange
        var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        var cached = await repository.GetByIdAsync(log.Id, o => o.Cache());

        // Act
        var single = await repository.GetByIdAsync(log.Id, o => o.Cache().Include(e => e.CompanyId));
        var multiple = await repository.GetByIdsAsync(new Ids(log.Id), o => o.Cache().Include(e => e.CompanyId));

        // Assert
        Assert.NotNull(cached);
        Assert.Null(cached.CompanyId);
        Assert.Equal(log.CompanyId, single?.CompanyId);
        Assert.Equal(log.CompanyId, Assert.Single(multiple).CompanyId);
    }

    [Theory]
    [InlineData("Include", true)]
    [InlineData("IncludeMask", true)]
    [InlineData("Exclude", false)]
    [InlineData("ExcludeMask", false)]
    public async Task GetByIdAsync_WithProjectionAndDefaultExcludes_UsesCacheOnlyWhenTheyStayExcluded(string projection, bool usesCache)
    {
        // Arrange
        var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        await repository.GetByIdAsync(log.Id, o => o.Cache());
        _cache.ResetStats();

        // Act: an explicit exclude replaces the default ones.
        var partial = await repository.GetByIdAsync(log.Id, o => projection switch
        {
            "Include" => o.Cache().Include(e => e.Message),
            "IncludeMask" => o.Cache().IncludeMask("message"),
            "Exclude" => o.Cache().Exclude(e => e.Message),
            _ => o.Cache().ExcludeMask("message")
        });

        // Assert
        Assert.NotNull(partial);
        Assert.Equal(usesCache ? null : log.CompanyId, partial.CompanyId);
        Assert.Equal(usesCache ? 1 : 0, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdAsync_WithIncludedDefaultExcludeAndCacheKey_IsAnsweredFromThatKey()
    {
        // Arrange
        var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        await repository.GetByIdAsync(log.Id, o => o.Cache("company").Include(e => e.CompanyId));
        _cache.ResetStats();

        // Act
        var cached = await repository.GetByIdAsync(log.Id, o => o.Cache("company").Include(e => e.CompanyId));

        // Assert
        Assert.Equal(log.CompanyId, cached?.CompanyId);
        Assert.Equal(1, _cache.Hits);
    }

    [Fact]
    public async Task FindOneAsync_WithIncludedDefaultExclude_IsNotAnsweredByDocumentUnderDefaultCacheKey()
    {
        // Arrange
        var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        var cached = await repository.FindOneAsync(q => q.Id(log.Id), o => o.DefaultCacheKey("default").Cache());

        // Act
        var hit = await repository.FindOneAsync(q => q.Id(log.Id).Include(e => e.CompanyId), o => o.DefaultCacheKey("default").Cache());

        // Assert
        Assert.NotNull(cached.Document);
        Assert.Null(cached.Document.CompanyId);
        Assert.Equal(log.CompanyId, hit.Document?.CompanyId);
    }

    [Fact]
    public async Task FindOneAsync_WithDefaultExcludesAndImmediateConsistency_CachesDocumentById()
    {
        // Arrange
        var repository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());

        // Act
        await repository.FindOneAsync(q => q.Id(log.Id), o => o.Cache("log").ImmediateConsistency());
        _cache.ResetStats();
        var cached = await repository.GetByIdAsync(log.Id, o => o.ReadCache());

        // Assert
        Assert.Equal(log.Id, cached?.Id);
        Assert.Equal(1, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdAsync_WithProjectionAndCacheKey_CachesPartialDocumentOnlyUnderThatKey()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache("partial").IncludeMask("id,name"));
        var full = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache());
        _cache.ResetStats();
        var cachedPartial = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache("partial").IncludeMask("id,name"));

        // Assert
        Assert.NotNull(full);
        Assert.Equal(employee.CompanyName, full.CompanyName);
        Assert.NotNull(cachedPartial);
        Assert.Equal(employee.Name, cachedPartial.Name);
        Assert.Null(cachedPartial.CompanyName);
        Assert.Equal(1, _cache.Hits);
    }

    [Theory]
    [InlineData("Include")]
    [InlineData("Exclude")]
    [InlineData("IncludeMask")]
    [InlineData("ExcludeMask")]
    public async Task FindOneAsync_WithQueryProjection_DoesNotCachePartialDocumentById(string projection)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var partial = await _employeeRepository.FindOneAsync(q => projection switch
        {
            "Include" => q.Id(employee.Id).Include(e => e.Id).Include(e => e.Name),
            "Exclude" => q.Id(employee.Id).Exclude(e => e.CompanyName),
            "IncludeMask" => q.Id(employee.Id).IncludeMask("id,name"),
            _ => q.Id(employee.Id).ExcludeMask("companyName")
        }, o => o.Cache("partial").ImmediateConsistency());
        var full = await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache());

        // Assert
        Assert.NotNull(partial.Document);
        Assert.Null(partial.Document.CompanyName);
        Assert.NotNull(full);
        Assert.Equal(employee.CompanyName, full.CompanyName);
    }

    [Fact]
    public async Task FindOneAsync_WithQueryProjectionAndDefaultCacheKey_IsAnsweredByCompleteDocument()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.FindOneAsync(q => q.Id(employee.Id), o => o.DefaultCacheKey("default").Cache());
        _cache.ResetStats();

        // Act
        var hit = await _employeeRepository.FindOneAsync(q => q.Id(employee.Id).Include(e => e.Name), o => o.DefaultCacheKey("default").Cache());

        // Assert
        Assert.Equal(employee, hit.Document);
        Assert.Equal(1, _cache.Hits);
    }

    [Theory]
    [InlineData("query")]
    [InlineData("options")]
    [InlineData("only-ids")]
    public async Task FindAsync_WithProjectionAndDefaultCacheKey_DoesNotCachePartialDocumentsUnderThatKey(string projection)
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());

        // Act
        var partial = await _employeeRepository.FindAsync(q => projection switch
        {
            "query" => q.Id(employee.Id).Include(e => e.Name),
            "only-ids" => q.Id(employee.Id).OnlyIds(),
            _ => q.Id(employee.Id)
        }, o => projection is "options" ? o.DefaultCacheKey("default").Cache().Include(e => e.Name) : o.DefaultCacheKey("default").Cache());
        var full = await _employeeRepository.FindAsync(q => q.Id(employee.Id), o => o.DefaultCacheKey("default").Cache());
        _cache.ResetStats();
        var cached = await _employeeRepository.FindAsync(q => q.Id(employee.Id), o => o.DefaultCacheKey("default").Cache());

        // Assert
        Assert.Null(Assert.Single(partial.Hits).Document?.CompanyName);
        Assert.Equal(employee.CompanyName, Assert.Single(full.Documents).CompanyName);
        Assert.Equal(employee.CompanyName, Assert.Single(cached.Documents).CompanyName);
        Assert.Equal(1, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdWithNullCacheKeyAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache(null!)));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache(null!)));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        Assert.Null(await _identityRepository.GetByIdAsync("not-yet", o => o.Cache(null!)));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Null(await _identityRepository.GetByIdAsync("not-yet", o => o.Cache(null!)));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var newIdentity = await _identityRepository.AddAsync(IdentityGenerator.Generate("not-yet"), o => o.Cache(null!));
        Assert.NotNull(newIdentity);
        Assert.NotNull(newIdentity.Id);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Equal(newIdentity, await _identityRepository.GetByIdAsync("not-yet", o => o.Cache(null!)));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
    }

    [Fact]
    public async Task GetByIdAnyIdsWithCacheAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        string cacheKey = _cache.Keys.Single();
        var cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        var results = await _identityRepository.GetByIdsAsync(new Ids(identity.Id), o => o.Cache());
        Assert.Single(results);
        Assert.Equal(identity, results.First());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(1, _cache.Misses);
        cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        await _identityRepository.InvalidateCacheAsync(identity);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        results = await _identityRepository.GetByIdsAsync(new Ids(identity.Id), o => o.Cache());
        Assert.Single(results);
        Assert.Equal(identity, results.First());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
        cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);

        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        Assert.Equal(1, _cache.Count);
        Assert.Equal(5, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
        cacheValue = await _cache.GetAsync<IEnumerable<FindHit<Identity>>>(cacheKey);
        Assert.True(cacheValue.HasValue);
        Assert.Equal(identity, cacheValue.Value.Single().Document);
    }

    [Fact]
    public async Task GetByIdWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: utcNow.AddDays(-1)));
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var nowLog = await _dailyRepository.AddAsync(LogEventGenerator.Default);
        Assert.NotNull(nowLog);
        Assert.NotNull(nowLog.Id);

        Assert.Equal(yesterdayLog, await _dailyRepository.GetByIdAsync(yesterdayLog.Id));
        Assert.Equal(nowLog, await _dailyRepository.GetByIdAsync(nowLog.Id));
    }

    [Fact]
    public async Task GetByIdWithOutOfSyncIndexAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId(yesterday).ToString(), createdUtc: yesterday));
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        Assert.Equal(yesterdayLog, await _dailyRepository.GetByIdAsync(yesterdayLog.Id));
    }

    [Fact]
    public async Task GetByIdsAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.GetByIdsAsync(new[] { identity1.Id, identity2.Id });
        Assert.NotNull(results);
        Assert.Equal(2, results.Count);
    }

    [Fact]
    public async Task GetByIdsWithInvalidIdAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Generate());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        var result = await _identityRepository.GetByIdsAsync((Ids)null!);
        Assert.Empty(result);

        result = await _identityRepository.GetByIdsAsync(new string[] { null! });
        Assert.Empty(result);

        result = await _identityRepository.GetByIdsAsync(new[] { IdentityGenerator.Default.Id, identity.Id });
        Assert.Single(result);
    }

    [Fact]
    public async Task GetByIdsWithCachingAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default);
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        var results = await _identityRepository.GetByIdsAsync(new Ids(identity1.Id), o => o.Cache());
        Assert.NotNull(results);
        Assert.Single(results);
        Assert.Equal(identity1, results.First());
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Misses);

        results = await _identityRepository.GetByIdsAsync(new Ids(identity1.Id, identity2.Id), o => o.Cache());
        Assert.NotNull(results);
        Assert.Equal(2, results.Count);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        results = await _identityRepository.GetByIdsAsync(new Ids(identity1.Id, identity2.Id), o => o.Cache());
        Assert.NotNull(results);
        Assert.Equal(2, results.Count);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var identity = await _identityRepository.GetByIdAsync(identity1.Id, o => o.Cache());
        Assert.Equal(identity1, identity);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(4, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        results = await _identityRepository.GetByIdsAsync(new Ids(identity1.Id, identity2.Id, "not-yet"), o => o.Cache());
        Assert.NotNull(results);
        Assert.Equal(3, _cache.Count);
        Assert.Equal(6, _cache.Hits);
        Assert.Equal(3, _cache.Misses);
        Assert.Equal(2, results.Count);

        results = await _identityRepository.GetByIdsAsync(new Ids(identity1.Id, identity2.Id, "not-yet"), o => o.Cache());
        Assert.NotNull(results);
        Assert.Equal(3, _cache.Count);
        Assert.Equal(9, _cache.Hits);
        Assert.Equal(3, _cache.Misses);
        Assert.Equal(2, results.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithCacheAndMissingTimeSeriesDocument_ReturnsFoundDocuments(bool readOnlyCache)
    {
        // Arrange
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        var ids = new Ids(log.Id, ObjectId.GenerateNewId().ToString());

        // Act
        var results = await _dailyRepository.GetByIdsAsync(ids, o => readOnlyCache ? o.ReadCache() : o.Cache());
        _cache.ResetStats();
        var cached = await _dailyRepository.GetByIdAsync(log.Id, o => o.ReadCache());

        // Assert: the search for the missing document found nothing, so the other one is cached by ID.
        Assert.Equal(log, Assert.Single(results));
        Assert.Equal(log, cached);
        Assert.Equal(readOnlyCache ? 0 : 1, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdsAsync_WhenCachedDocumentIsInvalidatedDuringRead_DoesNotCacheItAgain()
    {
        // Arrange
        var repository = new DailyLogEventRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency().Cache());
        repository.BeforeQuery.AddHandler((_, _) => repository.InvalidateCacheAsync(log.Id));

        // Act: the search for the missing document runs after the other one was read from the cache.
        await repository.GetByIdsAsync(new Ids(log.Id, ObjectId.GenerateNewId().ToString()), o => o.Cache());
        _cache.ResetStats();
        await repository.GetByIdAsync(log.Id, o => o.ReadCache());

        // Assert
        Assert.Equal(0, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdsAsync_WhenFoundByEventuallyConsistentSearch_DoesNotCacheDocumentsById()
    {
        // Arrange: the ID maps to today's index but the document lives in yesterday's, so only a search can find it.
        var searched = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(),
            date: DateTimeOffset.UtcNow.AddDays(-1)), o => o.ImmediateConsistency());
        var read = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        var ids = new Ids(searched.Id, read.Id);

        // Act
        var results = await _dailyRepository.GetByIdsAsync(ids, o => o.Cache("search"));
        _cache.ResetStats();
        await _dailyRepository.GetByIdsAsync(ids, o => o.ReadCache());

        // Assert
        Assert.Equal(2, results.Count);
        Assert.Equal(0, _cache.Hits);
    }

    [Fact]
    public async Task GetByIdsWithInvalidIdAndCachingAsync()
    {
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Generate());
        Assert.NotNull(identity);
        Assert.NotNull(identity.Id);

        var result = await _identityRepository.GetByIdsAsync((Ids)null!, o => o.Cache());
        Assert.Empty(result);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        result = await _identityRepository.GetByIdsAsync(new Ids((string)null!), o => o.Cache());
        Assert.Empty(result);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(0, _cache.Misses);

        result = await _identityRepository.GetByIdsAsync(new Ids(IdentityGenerator.Default.Id, identity.Id, null!), o => o.Cache());
        Assert.Single(result);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Misses);
    }

    [Fact]
    public async Task GetByIdsWithTimeSeriesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: utcNow.AddDays(-1)));
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var nowLog = await _dailyRepository.AddAsync(LogEventGenerator.Default);
        Assert.NotNull(nowLog);
        Assert.NotNull(nowLog.Id);

        var results = await _dailyRepository.GetByIdsAsync(new[] { yesterdayLog.Id, nowLog.Id });
        Assert.NotNull(results);
        Assert.Equal(2, results.Count);
    }

    [Fact]
    public async Task GetByIdsWithOutOfSyncIndexAsync()
    {
        var utcNow = DateTime.UtcNow;
        var yesterday = utcNow.AddDays(-1);
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(ObjectId.GenerateNewId(yesterday).ToString(), createdUtc: yesterday));
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var results = await _dailyRepository.GetByIdsAsync(new[] { yesterdayLog.Id });
        Assert.NotNull(results);
        Assert.Single(results);
    }

    [Fact]
    public async Task GetByIdsAsync_WithItemError_DoesNotCacheDocumentAsNotFound()
    {
        // Arrange
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
        await CloseIndexAsync(_configuration.Identities.Name);

        // Act & Assert: the custom key misses, so the ID is read from the closed index.
        Assert.Empty(await _identityRepository.GetByIdsAsync([identity.Id], o => o.Cache("custom").ThrowOnMultiGetErrors(false)));

        // Act & Assert: the document cached by ID before the failure is still there.
        Assert.Equal(identity, await _identityRepository.GetByIdAsync(identity.Id, o => o.Cache()));
    }

    [Fact]
    public async Task GetByIdsAsync_WithItemErrorsAndThrowOnMultiGetErrors_Throws()
    {
        // Arrange
        var identities = IdentityGenerator.GenerateIdentities(12);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());
        var ids = new Ids(identities.Select(i => i.Id));
        await CloseIndexAsync(_configuration.Identities.Name);

        // Act & Assert
        Assert.Empty(await _identityRepository.GetByIdsAsync(ids));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() => _identityRepository.GetByIdsAsync(ids, o => o.Cache().ThrowOnMultiGetErrors()));

        // Assert
        Assert.StartsWith("Error getting 12 document(s)", exception.Message);
        Assert.Contains(identities[0].Id, exception.Message);
        Assert.Contains("index_closed_exception", exception.Message);
        Assert.EndsWith("and 2 more", exception.Message);
        var errors = Assert.IsAssignableFrom<IReadOnlyCollection<MultiGetError>>(exception.Data["MultiGetErrors"]);
        Assert.Equal(identities.Select(i => i.Id).Order(), errors.Select(e => e.Id).Order());
        Assert.Equal(0, _cache.Count);
    }

    [Fact]
    public async Task GetByIdsAsync_WithMissingDocumentAndThrowOnMultiGetErrors_ReturnsFoundDocuments()
    {
        // Arrange
        var identity = await _identityRepository.AddAsync(IdentityGenerator.Generate());

        // Act
        var results = await _identityRepository.GetByIdsAsync([identity.Id, "missing"], o => o.ThrowOnMultiGetErrors());

        // Assert
        Assert.Equal(identity, Assert.Single(results));
    }

    [Fact]
    public async Task GetByIdsAsync_WithMissingDailyIndexAndThrowOnMultiGetErrors_ReturnsFoundDocuments()
    {
        // Arrange
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        var outOfSyncLog = await AddOutOfSyncLogAsync(2000);
        string missingId = GenerateLogId(2001);

        // Act
        var results = await _dailyRepository.GetByIdsAsync([log.Id, outOfSyncLog.Id, missingId], o => o.ThrowOnMultiGetErrors());

        // Assert
        Assert.Equal(new[] { log.Id, outOfSyncLog.Id }.Order(), results.Select(l => l.Id).Order());
    }

    [Fact]
    public async Task GetByIdsAsync_WithMissingIndexAndThrowOnMultiGetErrors_ReturnsNoDocuments()
    {
        // Arrange
        // Daily indexes are only created when a document is added.
        var response = await _client.Indices.DeleteAsync(_configuration.Identities.Name, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Act & Assert
        Assert.Empty(await _identityRepository.GetByIdsAsync([GenerateLogId(2000)], o => o.ThrowOnMultiGetErrors()));
        Assert.Empty(await _dailyRepository.GetByIdsAsync([GenerateLogId(2000)], o => o.ThrowOnMultiGetErrors()));
    }

    [Fact]
    public async Task GetByIdsAsync_WithFallbackSearchOfMissingAndExistingIndexesAndThrowOnMultiGetErrors_Throws()
    {
        // Arrange
        var log = await AddOutOfSyncLogAsync(2000);
        _dailyRepository.BeforeQuery.AddSyncHandler((_, args) => args.Query.Index(DateTime.UtcNow.AddDays(-1), DateTime.UtcNow));

        // Act & Assert
        // Elasticsearch rejects the whole search because yesterday has no index, so the document in today's index isn't found.
        await Assert.ThrowsAsync<DocumentException>(() => _dailyRepository.GetByIdsAsync([log.Id], o => o.ThrowOnMultiGetErrors()));
        Assert.Equal(log, Assert.Single(await _dailyRepository.GetByIdsAsync([log.Id], o => o.ThrowOnMultiGetErrors(false))));
    }

    [Fact]
    public async Task GetByIdsAsync_WithUnreadableDailyIndexAndThrowOnMultiGetErrors_ThrowsOnlyWhenFallbackMissesDocument()
    {
        // Arrange
        var outOfSyncLog = await AddOutOfSyncLogAsync(2000);
        string unreadableId = GenerateLogId(2001);

        // These indexes aren't part of the repository's alias, so the fallback search succeeds without them.
        foreach (string day in new[] { "2000.01.01", "2001.01.01" })
            await CreateUnavailableIndexAsync($"daily-logevents-v1-{day}", $"daily-logevents-{day}");

        // Act & Assert
        Assert.Equal(outOfSyncLog, Assert.Single(await _dailyRepository.GetByIdsAsync([outOfSyncLog.Id], o => o.ThrowOnMultiGetErrors())));

        // Act
        var exception = await Assert.ThrowsAsync<DocumentException>(() =>
            _dailyRepository.GetByIdsAsync([outOfSyncLog.Id, unreadableId], o => o.ThrowOnMultiGetErrors()));

        // Assert
        Assert.Contains(unreadableId, exception.Message);
        Assert.DoesNotContain(outOfSyncLog.Id, exception.Message);
    }

    [Fact]
    public async Task GetByIdsAsync_WithUnavailableDailyIndex_ReturnsReadableDocuments()
    {
        // Arrange
        var log = await AddOutOfSyncLogAsync(2000);
        await CreateUnavailableIndexAsync("daily-logevents-v1-2001.01.01", _configuration.DailyLogEvents.Name);

        // Act
        var results = await _dailyRepository.GetByIdsAsync([log.Id], o => o.ThrowOnMultiGetErrors(false));

        // Assert
        Assert.Equal(log, Assert.Single(results));
    }

    [Theory]
    [InlineData("offset")]
    [InlineData("search-after")]
    [InlineData("search-before")]
    [InlineData("scroll")]
    public async Task GetByIdsAsync_WithOptionsFromPagedSearch_ReturnsAllDocuments(string paging)
    {
        // Arrange
        var logs = await AddOutOfSyncLogsAsync(3);

        // Moving to another page changes the options that the search was started with.
        var options = new CommandOptions<LogEvent>().PageLimit(1).SearchAfterPaging(paging.StartsWith("search")).ThrowOnMultiGetErrors();
        if (paging is "scroll")
            options.SnapshotPaging();
        var page = await _dailyRepository.FindAsync(new RepositoryQuery<LogEvent>(), options);
        if (paging is "scroll")
            options.SnapshotPagingScrollId(page);
        else
            Assert.True(await page.NextPageAsync());
        if (paging is "search-before")
            options.SearchBeforeToken(page.GetSearchBeforeToken(), _serializer);

        // Act
        var results = await _dailyRepository.GetByIdsAsync(new Ids(logs.Select(l => l.Id)), options);

        // Assert
        Assert.Equal(logs.Select(l => l.Id).Order(), results.Select(l => l.Id).Order());
    }

    [Fact]
    public async Task GetByIdsAsync_WithRoutedDocumentRequestedWithoutRoutingAndThrowOnMultiGetErrors_ReturnsFallbackDocument()
    {
        // Arrange
        using var repository = new RoutedLogEventRepository(_configuration);
        var log = await repository.AddAsync(LogEventGenerator.Generate(GenerateLogId(2000), createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
        await CreateUnavailableIndexAsync("daily-logevents-v1-2000.01.01", "daily-logevents-2000.01.01");

        // Act
        var results = await repository.GetByIdsAsync([log.Id], o => o.ThrowOnMultiGetErrors());

        // Assert
        Assert.Equal(log, Assert.Single(results));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task GetByIdsAsync_WithIncompleteFallbackSearchAndThrowOnMultiGetErrors_ThrowsWithoutLeakingContexts(int failingSearch)
    {
        // Arrange
        // The fallback searches for 1000 IDs at a time.
        var logs = await AddOutOfSyncLogsAsync(1001);
        var ids = new Ids(logs.Select(l => l.Id));

        const string unavailableIndex = "daily-logevents-v1-2001.01.01";
        int search = 0;
        _dailyRepository.BeforeQuery.AddHandler(async (_, _) =>
        {
            if (++search == failingSearch)
                await CreateUnavailableIndexAsync(unavailableIndex, _configuration.DailyLogEvents.Name);
        });

        CommandOptionsDescriptor<LogEvent>[] pagingModes =
        [
            o => o,
            o => o.SnapshotPaging(),
            o => o.SearchAfterPaging(SearchAfterPagingMode.PointInTime),
            o => o.AsyncQuery(TimeSpan.Zero)
        ];

        // Act & Assert
        foreach (var paging in pagingModes)
        {
            search = 0;
            await Assert.ThrowsAsync<DocumentException>(() => _dailyRepository.GetByIdsAsync(ids, o => paging(o).ThrowOnMultiGetErrors()));
            Assert.Equal(failingSearch, search);

            await _client.Indices.DeleteAsync(unavailableIndex, TestCancellationToken);
        }

        // Assert
        var stats = await _client.Indices.StatsAsync(s => s.Indices(_configuration.DailyLogEvents.Name), TestCancellationToken);
        Assert.Equal(0, stats.All.Total!.Search!.OpenContexts);
        Assert.Equal(0, stats.All.Total.Search.ScrollTotal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetByIdsAsync_WithFallbackSearchPastResultWindow_ReturnsAllDocuments(bool throwOnMultiGetErrors)
    {
        // Arrange
        // The fallback reads 1000 documents per page, so a second page would pass this window.
        var logs = await AddOutOfSyncLogsAsync(1001);
        var response = await _client.Indices.PutSettingsAsync(_configuration.DailyLogEvents.Name, r => r.Settings(s => s.MaxResultWindow(2000)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Act
        var results = await _dailyRepository.GetByIdsAsync(new Ids(logs.Select(l => l.Id)), o => o.ThrowOnMultiGetErrors(throwOnMultiGetErrors));

        // Assert
        Assert.Equal(logs.Select(l => l.Id).Order(), results.Select(l => l.Id).Order());
    }

    [Fact]
    public async Task GetByIdsAsync_WithFallbackSearchAndIdsSharedByIndexes_ReturnsEveryDocument()
    {
        // Arrange
        // Three daily indexes contain a document for each ID, so the first 1000 IDs match more than one page of documents.
        var logs = await AddOutOfSyncLogsAsync(1001);
        foreach (int daysAgo in new[] { 1, 2 })
            await _dailyRepository.AddAsync(logs.Select(l => LogEventGenerator.Generate(l.Id, createdUtc: DateTime.UtcNow.AddDays(-daysAgo))).ToList(), o => o.ImmediateConsistency());

        // The fallback reads 1000 documents per page, so a second page would pass this window.
        var response = await _client.Indices.PutSettingsAsync(_configuration.DailyLogEvents.Name, r => r.Settings(s => s.MaxResultWindow(2000)), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);

        // Act
        var results = await _dailyRepository.GetByIdsAsync(new Ids(logs.Select(l => l.Id)));

        // Assert
        Assert.Equal(3003, results.Count);
        Assert.Equal(3003, results.Select(l => (l.Id, l.Date)).Distinct().Count());
    }

    [Fact]
    public async Task FindAsync_WithMissingDailyIndexAndThrowOnMultiGetErrors_ReturnsDocuments()
    {
        // Arrange
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());

        // Act
        // A repository can turn the option on for every operation. Searches still skip days that have no index.
        var results = await _dailyRepository.FindAsync(q => q.Index(DateTime.UtcNow.AddDays(-3), DateTime.UtcNow), o => o.ThrowOnMultiGetErrors());

        // Assert
        Assert.Equal(log, Assert.Single(results.Documents));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("custom")]
    public async Task GetByIdsAsync_WithCachingAndFallbackSearch_ReturnsRequestedDocuments(string? cacheKey)
    {
        // Arrange
        // Neither document is in the index its ID maps to, so only the fallback search finds them.
        var log1 = await AddOutOfSyncLogAsync(2000);
        var log2 = await AddOutOfSyncLogAsync(2001);

        // Act & Assert
        Assert.Equal(log1, Assert.Single(await _dailyRepository.GetByIdsAsync([log1.Id], o => o.Cache(cacheKey))));

        // Act
        var results = await _dailyRepository.GetByIdsAsync([log1.Id, log2.Id], o => o.Cache(cacheKey));

        // Assert
        Assert.Equal([log1.Id, log2.Id], results.Select(l => l.Id).Order());
    }

    [Fact]
    public async Task GetByIdsAsync_WithProjectionInOneFallbackSearch_DoesNotCacheDocumentsById()
    {
        // Arrange
        // The fallback searches for 1000 IDs at a time, and a handler limits the fields of the first search only.
        var logs = await AddOutOfSyncLogsAsync(1001);
        var ids = new Ids(logs.Select(l => l.Id));
        int searches = 0;
        _dailyRepository.BeforeQuery.AddSyncHandler((_, args) =>
        {
            if (++searches is 1)
                args.Options.Include("id");
        });

        // Act
        var results = await _dailyRepository.GetByIdsAsync(ids, o => o.Cache().ImmediateConsistency());

        // Assert
        Assert.Equal(1001, results.Count);
        Assert.Equal(2, searches);

        // Act
        _cache.ResetStats();
        await _dailyRepository.GetByIdsAsync(ids, o => o.ReadCache());

        // Assert
        Assert.Equal(0, _cache.Hits);
    }

    [Fact]
    public async Task RemoveAsync_WithFallbackSearch_RemovesDocument()
    {
        // Arrange
        var log = await AddOutOfSyncLogAsync(2000);

        // Act
        await _dailyRepository.RemoveAsync(log.Id, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(0, await _dailyRepository.CountAsync());
    }

    [Fact]
    public async Task GetAllAsync()
    {
        var identities = IdentityGenerator.GenerateIdentities(25);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        var results = await _identityRepository.GetAllAsync(o => o.PageLimit(100));
        Assert.NotNull(results);
        Assert.Equal(25, results.Total);
        Assert.Equal(25, results.Documents.Count);
        Assert.Equal(identities.OrderBy(i => i.Id), results.Documents.OrderBy(i => i.Id));

        results = await _identityRepository.GetAllAsync();
        Assert.NotNull(results);
        Assert.Equal(25, results.Total);
        Assert.Equal(10, results.Documents.Count);

        Assert.True(await results.NextPageAsync());
        Assert.Equal(10, results.Documents.Count);
        Assert.Equal(2, results.Page);
        Assert.Equal(25, results.Total);
        Assert.True(results.HasMore);

        Assert.True(await results.NextPageAsync());
        Assert.Equal(5, results.Documents.Count);
        Assert.Equal(3, results.Page);
        Assert.Equal(25, results.Total);
        Assert.False(results.HasMore);
    }

    [Fact]
    public async Task GetAllWithPagingAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.GetAllAsync(o => o.PageLimit(1));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Equal(2, results.Total);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.Equal(2, results.Total);
        Assert.False(results.HasMore);
        var secondDoc = results.Documents.First();

        Assert.False(await results.NextPageAsync());
        Assert.Empty(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(2, results.Total);

        var secondPageResults = await _identityRepository.GetAllAsync(o => o.PageNumber(2).PageLimit(1));
        Assert.Equal(secondDoc, secondPageResults.Documents.First());
    }

    [Fact]
    public async Task GetAllWithSnapshotPagingAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);

        var allIds = new HashSet<string> { identity1.Id, identity2.Id };

        await _client.ClearScrollAsync(cancellationToken: TestCancellationToken);
        long baselineScrollCount = await GetCurrentScrollCountAsync();

        var results = await _identityRepository.GetAllAsync(o => o.PageLimit(1).SnapshotPagingLifetime(TimeSpan.FromMinutes(10)));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Contains(results.Documents.First().Id, allIds);
        var firstPageId = results.Documents.First().Id;
        Assert.Equal(2, results.Total);
        long currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount + 1, currentScrollCount);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.Equal(2, results.Total);
        Assert.Contains(results.Documents.First().Id, allIds);
        Assert.NotEqual(firstPageId, results.Documents.First().Id); // Ensure we got a different document
        // returns true even though there are no more results because we don't know if there are more or not for scrolls until we try to get the next page
        Assert.True(results.HasMore);
        var secondDoc = results.Documents.First();
        currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount + 1, currentScrollCount);

        Assert.False(await results.NextPageAsync());
        Assert.Empty(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(2, results.Total);
        currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount, currentScrollCount);

        var secondPageResults = await _identityRepository.GetAllAsync(o => o.PageNumber(2).PageLimit(1));
        Assert.Equal(secondDoc, secondPageResults.Documents.First());

        // make sure a scroll that only has a single page will clear the scroll immediately
        results = await _identityRepository.GetAllAsync(o => o.PageLimit(5).SnapshotPagingLifetime(TimeSpan.FromMinutes(10)));
        Assert.NotNull(results);
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.Equal(identity2.Id, results.Documents.Last().Id);
        Assert.Equal(2, results.Total);
        currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount, currentScrollCount);

        // use while loop and verify scroll is cleared
        var findResults = await _identityRepository.GetAllAsync(o => o.PageLimit(1).SnapshotPagingLifetime(TimeSpan.FromMinutes(10)));
        do
        {
            Assert.Single(findResults.Documents);
            Assert.Equal(2, findResults.Total);

            currentScrollCount = await GetCurrentScrollCountAsync();
            Assert.Equal(baselineScrollCount + 1, currentScrollCount);
        } while (await findResults.NextPageAsync());

        currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount, currentScrollCount);

        findResults = await _identityRepository.GetAllAsync(o => o.PageLimit(5).SnapshotPagingLifetime(TimeSpan.FromMinutes(10)));
        do
        {
            Assert.Equal(2, findResults.Documents.Count);
            Assert.Equal(1, findResults.Page);
            Assert.Equal(2, findResults.Total);

            currentScrollCount = await GetCurrentScrollCountAsync();
            Assert.Equal(baselineScrollCount, currentScrollCount);
        } while (await findResults.NextPageAsync());

        currentScrollCount = await GetCurrentScrollCountAsync();
        Assert.Equal(baselineScrollCount, currentScrollCount);
    }

    private async Task<long> GetCurrentScrollCountAsync()
    {
        var stats = await _client.Nodes.StatsAsync();
        var nodeStats = stats.Nodes!.First().Value;
        return nodeStats.Indices!.Search!.ScrollCurrent;
    }

    [Fact]
    public async Task GetAllWithAsyncQueryAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.GetAllAsync(o => o.AsyncQuery(TimeSpan.FromMinutes(1)));
        Assert.NotNull(results);
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);

        string? asyncQueryId = results.GetAsyncQueryId();
        Assert.Null(asyncQueryId);
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        results = await _identityRepository.GetAllAsync(o => o.AsyncQueryId(asyncQueryId!, TimeSpan.FromMinutes(1)));
        Assert.NotNull(results);
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);

        Assert.Equal(asyncQueryId, results.GetAsyncQueryId());
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        results = await _identityRepository.GetAllAsync(o => o.AsyncQueryId(asyncQueryId!, TimeSpan.FromMinutes(1), autoDelete: true));
        Assert.NotNull(results);
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);

        Assert.Null(results.GetAsyncQueryId());
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        await _identityRepository.AddAsync(IdentityGenerator.GenerateIdentities(1000), o => o.ImmediateConsistency());

        results = await _identityRepository.GetAllAsync(o => o.AsyncQuery(TimeSpan.Zero));
        Assert.NotNull(results);
        Assert.Empty(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Empty(results.Documents);
        Assert.Equal(0, results.Total);

        asyncQueryId = results.GetAsyncQueryId();
        Assert.NotNull(asyncQueryId);
        Assert.True(results.IsAsyncQueryPartial());
        Assert.True(results.IsAsyncQueryRunning());

        await _identityRepository.RemoveQueryAsync(asyncQueryId);

        // getting query that doesn't exist returns empty (don't love it, but other things are doing similar)
        await Assert.ThrowsAsync<AsyncQueryNotFoundException>(() => _identityRepository.GetAllAsync(o => o.AsyncQueryId(asyncQueryId!)));

        // removing query that does not exist to make sure it doesn't throw
        await _identityRepository.RemoveQueryAsync(asyncQueryId);

        // setting to null is ignored
        await _identityRepository.GetAllAsync(o => o.AsyncQueryId(null!));
    }

    [Fact]
    public async Task CountWithAsyncQueryAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.CountAsync(o => o.AsyncQuery(TimeSpan.FromMinutes(1)));
        Assert.NotNull(results);
        Assert.Equal(2, results);

        string? asyncQueryId = results.GetAsyncQueryId();
        Assert.Null(asyncQueryId);
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        results = await _identityRepository.CountAsync(o => o.AsyncQueryId(asyncQueryId!, TimeSpan.FromMinutes(1)));
        Assert.NotNull(results);
        Assert.Equal(2, results);
        Assert.Equal(2, results.Total);

        Assert.Equal(asyncQueryId, results.GetAsyncQueryId());
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        results = await _identityRepository.CountAsync(o => o.AsyncQueryId(asyncQueryId!, TimeSpan.FromMinutes(1), autoDelete: true));
        Assert.NotNull(results);
        Assert.Equal(2, results);
        Assert.Equal(2, results.Total);

        Assert.Null(results.GetAsyncQueryId());
        Assert.False(results.IsAsyncQueryPartial());
        Assert.False(results.IsAsyncQueryRunning());

        await _identityRepository.AddAsync(IdentityGenerator.GenerateIdentities(1000), o => o.ImmediateConsistency());

        results = await _identityRepository.CountAsync(o => o.AsyncQuery(TimeSpan.Zero));
        Assert.NotNull(results);
        Assert.Equal(0, results);
        Assert.Equal(0, results.Total);

        asyncQueryId = results.GetAsyncQueryId();
        Assert.NotNull(asyncQueryId);
        Assert.True(results.IsAsyncQueryPartial());
        Assert.True(results.IsAsyncQueryRunning());

        await _identityRepository.RemoveQueryAsync(asyncQueryId);

        // getting query that doesn't exist returns empty (don't love it, but other things are doing similar)
        await _identityRepository.CountAsync(o => o.AsyncQueryId(asyncQueryId!));

        // removing query that does not exist to make sure it doesn't throw
        await _identityRepository.RemoveQueryAsync(asyncQueryId);

        // setting to null is ignored
        await _identityRepository.GetAllAsync(o => o.AsyncQueryId(null!));
    }

    [Fact]
    public async Task CountWithAsyncQuery_PreservesFilter_ReturnsFilteredCount()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 30), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 30), o => o.ImmediateConsistency());

        // Act — sync count with filter
        var syncResult = await _employeeRepository.CountAsync(q => q.FilterExpression("age:30"));
        Assert.Equal(2, syncResult.Total);

        // Act — async count with same filter (should match sync)
        var asyncResult = await _employeeRepository.CountAsync(q => q.FilterExpression("age:30"), o => o.AsyncQuery(TimeSpan.FromMinutes(1)));
        Assert.Equal(2, asyncResult.Total);
    }

    [Fact]
    public async Task FindWithRuntimeFieldsAsync()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake", age: 3), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression("unmappedage:>20").RuntimeField("unmappedAge", ElasticRuntimeFieldType.Long));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
    }

    [Fact]
    public async Task FindWithResolvedRuntimeFieldsAsync()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake", age: 3), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression($"unmappedcompanyname:{employee1.CompanyName}"), o => o.RuntimeFieldResolver(f => String.Equals(f, "unmappedCompanyName", StringComparison.OrdinalIgnoreCase) ? Task.FromResult<ElasticRuntimeField?>(new ElasticRuntimeField { Name = "unmappedCompanyName", FieldType = ElasticRuntimeFieldType.Keyword }) : Task.FromResult<ElasticRuntimeField?>(null)));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
    }

    [Fact]
    public async Task CanUseOptInRuntimeFieldResolving()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake", age: 3), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression($"unmappedemailaddress:{employee1.UnmappedEmailAddress}"));
        Assert.NotNull(results);
        Assert.Empty(results.Documents);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression($"unmappedemailaddress:{employee1.UnmappedEmailAddress}"), o => o.EnableRuntimeFieldResolver());
        Assert.NotNull(results);
        Assert.Single(results.Documents);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression($"unmappedemailaddress:{employee1.UnmappedEmailAddress}"), o => o.EnableRuntimeFieldResolver(false));
        Assert.NotNull(results);
        Assert.Empty(results.Documents);
    }

    [Fact]
    public async Task FindWithSearchAfterPagingAsync()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        var results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging());
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);
        Assert.Null(results.GetSearchBeforeToken());
        Assert.NotEmpty(results.GetSearchAfterToken()!);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.Equal(2, results.Total);
        Assert.Equal(employee2.Id, results.Documents.First().Id);
        Assert.False(results.HasMore);
        string? searchBeforeToken = results.GetSearchBeforeToken();
        Assert.NotEmpty(searchBeforeToken!);
        Assert.Null(results.GetSearchAfterToken());

        Assert.False(await results.NextPageAsync());
        Assert.Empty(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(2, results.Total);

        // Search after with no sort.
        results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SearchAfterPaging());
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);
        Assert.Null(results.GetSearchBeforeToken());
        Assert.NotEmpty(results.GetSearchAfterToken()!);

        // try search before
        results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchBeforeToken(searchBeforeToken!, _serializer));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);
        Assert.Null(results.GetSearchBeforeToken());
        Assert.NotEmpty(results.GetSearchAfterToken()!);

        results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(5).SearchAfterPaging());
        Assert.NotNull(results);
        Assert.Equal(2, results.Documents.Count);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.Equal(employee2.Id, results.Documents.Last().Id);
        Assert.Equal(2, results.Total);

        // use while loop
        var findResults = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging());
        do
        {
            Assert.Single(findResults.Documents);
            Assert.Equal(2, findResults.Total);
        } while (await findResults.NextPageAsync());

        findResults = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(5).SearchAfterPaging());
        do
        {
            Assert.Equal(2, findResults.Documents.Count);
            Assert.Equal(1, findResults.Page);
            Assert.Equal(2, findResults.Total);
        } while (await findResults.NextPageAsync());
    }

    [Fact]
    public async Task FindAsync_WithSearchAfterPagingLiveModeAndUnstableSortAcrossMultiplePages_LogsWarningOnce()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Eric"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;

        // Act
        // The same ICommandOptions instance is reused by NextPageAsync(), so BuildAsync runs once per
        // page; the warning must only be logged once per paging session, not once per page.
        var results = await _employeeRepository.FindAsync(q => q.Sort("_doc"), o => o.PageLimit(1).SearchAfterPaging());
        int pageCount = 1;
        while (await results.NextPageAsync())
            pageCount++;

        // Assert
        Assert.True(pageCount >= 3);
        Assert.Single(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains("_doc") && l.Message.Contains("search_after"));
    }

    [Theory]
    [InlineData("_doc")]
    [InlineData("_score")]
    public async Task FindAsync_WithSearchAfterPagingLiveModeAndUnstableSort_LogsWarning(string unstableSortField)
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;

        // Act
        var results = await _employeeRepository.FindAsync(q => q.Sort(unstableSortField), o => o.PageLimit(1).SearchAfterPaging());

        // Assert
        Assert.NotNull(results);
        Assert.Contains(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains(unstableSortField) && l.Message.Contains("search_after"));
    }

    [Theory]
    [InlineData("_doc")]
    [InlineData("_score")]
    public async Task FindAsync_WithSearchAfterPagingPointInTimeModeAndUnstableSort_DoesNotLogWarning(string unstableSortField)
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;

        // Act
        // A Point-In-Time snapshot keeps the sort key stable across the paging session, so no warning is expected.
        var results = await _employeeRepository.FindAsync(q => q.Sort(unstableSortField), o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));

        // Assert
        Assert.NotNull(results);
        Assert.DoesNotContain(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains(unstableSortField) && l.Message.Contains("search_after"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FindAsync_WithSearchAfterPagingLiveModeAndTypedScoreOrDocSort_LogsWarning(bool useDocSort)
    {
        // Arrange
        // SortOptions is a discriminated union: Elasticsearch's client models an explicit "_doc" or
        // "_score" sort as a typed Doc/Score variant (ScoreSort), not just as a FieldSort literally
        // named "_doc"/"_score". The unstable-sort check must catch both shapes.
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;
        var sort = useDocSort ? new SortOptions { Doc = new ScoreSort() } : new SortOptions { Score = new ScoreSort() };
        string expectedField = useDocSort ? "_doc" : "_score";

        // Act
        var results = await _employeeRepository.FindAsync(
            q => q.AddCollectionOptionValue<IRepositoryQuery<Employee>, SortOptions>(SortQueryExtensions.SortsKey, sort),
            o => o.PageLimit(1).SearchAfterPaging());

        // Assert
        Assert.NotNull(results);
        Assert.Contains(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains(expectedField) && l.Message.Contains("search_after"));
    }

    [Fact]
    public async Task FindAsync_WithSearchAfterPagingAndExplicitStableSort_DoesNotLogWarning()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;

        // Act
        var results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging());

        // Assert
        Assert.NotNull(results);
        Assert.DoesNotContain(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains("search_after"));
    }

    [Fact]
    public async Task FindAsync_WithSearchAfterPagingAndNoExplicitSort_DoesNotLogWarning()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        int start = Log.LogEntries.Count;

        // Act
        // No explicit sort means only the library's implicit id tiebreaker is used, which is stable.
        var results = await _employeeRepository.FindAsync(q => q, o => o.PageLimit(1).SearchAfterPaging());

        // Assert
        Assert.NotNull(results);
        Assert.DoesNotContain(Log.LogEntries.Skip(start), l => l.LogLevel == LogLevel.Warning && l.Message.Contains("search_after"));
    }

    [Fact]
    public async Task FindAsync_WithSearchAfterPagingAndTrackTotalHitsDisabled_DoesNotReturnExactTotal()
    {
        // Arrange
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Charlie"), o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        // Act
        var results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging().TrackTotalHits(false));

        // Assert
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.True(results.HasMore);
        Assert.Null(results.GetSearchBeforeToken());
        Assert.False(String.IsNullOrEmpty(results.GetSearchAfterToken()));
        Assert.NotEqual(2, results.Total);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(employee2.Id, results.Documents.First().Id);
        Assert.False(results.HasMore);
        Assert.False(String.IsNullOrEmpty(results.GetSearchBeforeToken()));
        Assert.Null(results.GetSearchAfterToken());
        Assert.NotEqual(2, results.Total);
    }

    [Fact]
    public async Task FindAsync_WithPointInTimePaging_KeepsConsistentSnapshotAcrossPages()
    {
        // Arrange
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Charlie"), o => o.ImmediateConsistency());
        Assert.NotNull(employee1);
        Assert.NotNull(employee1.Id);

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        Assert.NotNull(employee2);
        Assert.NotNull(employee2.Id);

        await _client.ClearScrollAsync(cancellationToken: TestCancellationToken);
        long baselineScrollCount = await GetCurrentScrollCountAsync();

        // Act
        var results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));

        // Assert
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(employee1.Id, results.Documents.First().Id);
        Assert.True(results.HasMore);
        Assert.False(String.IsNullOrEmpty(results.GetPointInTimeId()));
        Assert.False(String.IsNullOrEmpty(results.GetSearchAfterToken()));
        Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

        var employee3 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Aaron"), o => o.ImmediateConsistency());
        Assert.NotNull(employee3);
        Assert.NotNull(employee3.Id);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(employee2.Id, results.Documents.First().Id);
        Assert.False(results.HasMore);
        Assert.DoesNotContain(results.Documents, e => e.Id == employee3.Id);
        Assert.False(String.IsNullOrEmpty(results.GetSearchBeforeToken()));
        Assert.Null(results.GetSearchAfterToken());
        Assert.False(String.IsNullOrEmpty(results.GetPointInTimeId()));
        Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());
    }

    [Fact]
    public async Task FindAsync_WithPointInTimePaging_SupportsBidirectionalWebCursorNavigation()
    {
        // Arrange
        var employees = new[] {
            await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Echo"), o => o.ImmediateConsistency()),
            await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Delta"), o => o.ImmediateConsistency()),
            await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Charlie"), o => o.ImmediateConsistency()),
            await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency()),
            await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Aaron"), o => o.ImmediateConsistency())
        };
        Assert.All(employees, employee => Assert.NotNull(employee?.Id));

        await _client.ClearScrollAsync(cancellationToken: TestCancellationToken);
        long baselineScrollCount = await GetCurrentScrollCountAsync();
        var pit = (ISupportPointInTime)_employeeRepository;
        string? pointInTimeId = null;

        try
        {
            // Act + Assert — navigate forward through pages
            var firstPage = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime));
            pointInTimeId = firstPage.GetPointInTimeId();

            Assert.False(String.IsNullOrEmpty(pointInTimeId));
            Assert.Equal(5, firstPage.Total);
            Assert.Equal(new[] { "Echo", "Delta" }, firstPage.Documents.Select(e => e.Name));
            Assert.True(firstPage.HasMore);
            Assert.Null(firstPage.GetSearchBeforeToken());
            Assert.False(String.IsNullOrEmpty(firstPage.GetSearchAfterToken()));
            Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

            var newEmployee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Foxtrot"), o => o.ImmediateConsistency());
            Assert.NotNull(newEmployee);
            Assert.NotNull(newEmployee.Id);

            var secondPage = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchAfterToken(firstPage.GetSearchAfterToken(), _serializer).TrackTotalHits(false));
            pointInTimeId = secondPage.GetPointInTimeId();

            Assert.False(String.IsNullOrEmpty(pointInTimeId));
            Assert.Equal(new[] { "Charlie", "Blake" }, secondPage.Documents.Select(e => e.Name));
            Assert.True(secondPage.HasMore);
            Assert.False(String.IsNullOrEmpty(secondPage.GetSearchBeforeToken()));
            Assert.False(String.IsNullOrEmpty(secondPage.GetSearchAfterToken()));
            Assert.NotEqual(6, secondPage.Total);
            Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

            var thirdPage = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchAfterToken(secondPage.GetSearchAfterToken(), _serializer).TrackTotalHits(false));
            pointInTimeId = thirdPage.GetPointInTimeId();

            Assert.False(String.IsNullOrEmpty(pointInTimeId));
            Assert.Equal(new[] { "Aaron" }, thirdPage.Documents.Select(e => e.Name));
            Assert.False(thirdPage.HasMore);
            Assert.False(String.IsNullOrEmpty(thirdPage.GetSearchBeforeToken()));
            Assert.Null(thirdPage.GetSearchAfterToken());
            Assert.DoesNotContain(thirdPage.Documents, e => e.Id == newEmployee.Id);
            Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

            // The caller supplied the PIT id, so the repo does NOT auto-close it even after the last page —
            // this is the explicit counter-case for auto-close scoping.
            var backToSecondPage = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchBeforeToken(thirdPage.GetSearchBeforeToken(), _serializer).TrackTotalHits(false));
            pointInTimeId = backToSecondPage.GetPointInTimeId();

            Assert.False(String.IsNullOrEmpty(pointInTimeId));
            Assert.Equal(new[] { "Charlie", "Blake" }, backToSecondPage.Documents.Select(e => e.Name));
            Assert.True(backToSecondPage.HasMore);
            Assert.False(String.IsNullOrEmpty(backToSecondPage.GetSearchBeforeToken()));
            Assert.False(String.IsNullOrEmpty(backToSecondPage.GetSearchAfterToken()));
            Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

            var backToFirstPage = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(2).SearchAfterPaging(SearchAfterPagingMode.PointInTime).PointInTimeId(pointInTimeId).SearchBeforeToken(backToSecondPage.GetSearchBeforeToken(), _serializer).TrackTotalHits(false));
            pointInTimeId = backToFirstPage.GetPointInTimeId();

            Assert.False(String.IsNullOrEmpty(pointInTimeId));
            Assert.Equal(new[] { "Echo", "Delta" }, backToFirstPage.Documents.Select(e => e.Name));
            Assert.False(backToFirstPage.HasMore);
            Assert.Null(backToFirstPage.GetSearchBeforeToken());
            Assert.False(String.IsNullOrEmpty(backToFirstPage.GetSearchAfterToken()));
            Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());

            Assert.True(await pit.ClosePointInTimeAsync(pointInTimeId));
            pointInTimeId = null;
        }
        finally
        {
            if (!String.IsNullOrEmpty(pointInTimeId))
                await pit.ClosePointInTimeAsync(pointInTimeId);
        }
    }

    [Fact]
    public async Task FindAsync_WithPointInTimePagingPagedToCompletion_ClosesPointInTime()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Charlie"), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake"), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Aaron"), o => o.ImmediateConsistency());

        await _client.ClearScrollAsync(cancellationToken: TestCancellationToken);
        long baselineScrollCount = await GetCurrentScrollCountAsync();

        // Act
        var results = await _employeeRepository.FindAsync(q => q.SortDescending(d => d.Name), o => o.PageLimit(1).SearchAfterPaging(SearchAfterPagingMode.PointInTime));
        while (await results.NextPageAsync())
        {
        }

        // Assert — PIT is closed by the repo without any manual ClosePointInTimeAsync call
        Assert.False(results.HasMore);
        string? finalPitId = results.GetPointInTimeId();
        Assert.Equal(baselineScrollCount, await GetCurrentScrollCountAsync());
        if (!String.IsNullOrEmpty(finalPitId))
            Assert.False(await ((ISupportPointInTime)_employeeRepository).ClosePointInTimeAsync(finalPitId));
    }

    [Fact]
    public async Task GetAllWithSearchAfterPagingWithCustomSortAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.FindAsync(q => q.SortDescending(d => d.Id), o => o.PageLimit(1).SearchAfterPaging());
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Equal(identity2.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);

        Assert.True(await results.NextPageAsync());
        Assert.Single(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.Equal(2, results.Total);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.False(results.HasMore);
        var secondDoc = results.Documents.First();

        Assert.False(await results.NextPageAsync());
        Assert.Empty(results.Documents);
        Assert.Equal(2, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(2, results.Total);
    }

    [Fact]
    public async Task GetAllAsync_WithNoSortAndPaging_ReturnsAllDocumentsWithoutDuplicates()
    {
        var identities = IdentityGenerator.GenerateIdentities(100);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        var results = await _identityRepository.GetAllAsync(o => o.PageLimit(10));
        var viewedIds = new HashSet<string?>();
        int pagedRecords = 0;
        do
        {
            viewedIds.AddRange(results.Hits.Select(h => h.Id));
            pagedRecords += results.Documents.Count;
        } while (await results.NextPageAsync());

        Assert.Equal(100, pagedRecords);
        Assert.Equal(100, viewedIds.Count);
        Assert.True(identities.All(e => viewedIds.Contains(e.Id)));
    }

    [Fact]
    public async Task GetAllAsync_WithNoSort_ReturnsDocumentsSortedByIdAscending()
    {
        var identities = IdentityGenerator.GenerateIdentities(100);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        var results = await _identityRepository.GetAllAsync(o => o.PageLimit(100));
        var ids = results.Documents.Select(d => d.Id).ToList();

        Assert.Equal(100, ids.Count);
        Assert.Equal(ids.OrderBy(id => id).ToList(), ids);
    }

    [Fact]
    public async Task FindAsync_WithNoSortAndPaging_ReturnsAllDocumentsWithoutDuplicates()
    {
        var identities = IdentityGenerator.GenerateIdentities(100);
        await _identityRepository.AddAsync(identities, o => o.ImmediateConsistency());

        var results = await _identityRepository.FindAsync(q => q, o => o.PageLimit(10));
        var viewedIds = new HashSet<string?>();
        int pagedRecords = 0;
        do
        {
            viewedIds.AddRange(results.Hits.Select(h => h.Id));
            pagedRecords += results.Documents.Count;
        } while (await results.NextPageAsync());

        Assert.Equal(100, pagedRecords);
        Assert.Equal(100, viewedIds.Count);
        Assert.True(identities.All(e => viewedIds.Contains(e.Id)));
    }

    [Fact]
    public async Task GetAllWithSearchAfterAsync()
    {
        var identity1 = await _identityRepository.AddAsync(IdentityGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(identity1);
        Assert.NotNull(identity1.Id);

        var identity2 = await _identityRepository.AddAsync(IdentityGenerator.Generate(), o => o.ImmediateConsistency());
        Assert.NotNull(identity2);
        Assert.NotNull(identity2.Id);

        var results = await _identityRepository.FindAsync(q => q.SortDescending(d => d.Id), o => o.PageLimit(1));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.True(results.HasMore);
        Assert.Equal(identity2.Id, results.Documents.First().Id);
        Assert.Equal(2, results.Total);

        results = await _identityRepository.FindAsync(q => q.SortDescending(d => d.Id), o => o.PageLimit(1).SearchAfter(results.Hits.First().GetSorts()!));
        Assert.Single(results.Documents);
        Assert.Equal(2, results.Total);
        Assert.Equal(identity1.Id, results.Documents.First().Id);
        Assert.False(results.HasMore);

        results = await _identityRepository.FindAsync(q => q.SortDescending(d => d.Id), o => o.PageLimit(1).SearchAfter(results.Hits.First().GetSorts()!));
        Assert.Empty(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(2, results.Total);
    }

    [Fact]
    public async Task GetAllWithAliasedDateRangeAsync()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(nextReview: DateTimeOffset.Now), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var results = await _employeeRepository.FindAsync(o => o.DateRange(DateTime.UtcNow.SubtractHours(1), DateTime.UtcNow, "next").AggregationsExpression("date:next"));
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        Assert.Single(results.Aggregations);
        Assert.True(results.Aggregations.ContainsKey("date_next"));
        var aggregation = Assert.IsType<BucketAggregate>(results.Aggregations["date_next"]);
        Assert.InRange(aggregation.Items.Count, 120, 121);
        Assert.Equal(0, aggregation.Total);
    }

    [Fact]
    public async Task GetWithDateRangeFilterExpressionHonoringTimeZoneAsync()
    {
        var chicagoTimeZone = TZConvert.GetTimeZoneInfo("America/Chicago");
        var asiaTimeZone = TZConvert.GetTimeZoneInfo("Asia/Shanghai");
        var utcNow = DateTime.UtcNow;
        var chicagoNow = TimeZoneInfo.ConvertTimeFromUtc(utcNow, chicagoTimeZone);
        var asiaNow = TimeZoneInfo.ConvertTimeFromUtc(utcNow, asiaTimeZone);
        _logger.LogInformation($"UTC: {utcNow:o} Chicago: {chicagoNow:o} Asia: {asiaNow:o}");

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(nextReview: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);
        var filter = $"next:[\"{utcNow.SubtractHours(1):o}\" TO \"{utcNow:o}\"]";
        var results = await _employeeRepository.FindAsync(o => o.FilterExpression(filter));
        _logger.LogInformation($"Count: {results.Total} - UTC range");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        filter = $"next:[\"{chicagoNow.SubtractHours(1):o}\" TO \"{chicagoNow:o}\"]^\"America/Chicago\"";
        results = await _employeeRepository.FindAsync(o => o.FilterExpression(filter));
        _logger.LogInformation($"Count: {results.Total} - Chicago range");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        filter = $"next:[\"{asiaNow.SubtractHours(1):o}\" TO \"{asiaNow:o}\"]^\"Asia/Shanghai\"";
        results = await _employeeRepository.FindAsync(o => o.FilterExpression(filter));
        _logger.LogInformation($"Count: {results.Total} - Asia range");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);
    }

    [Fact]
    public async Task GetWithDateRangeHonoringTimeZoneAsync()
    {
        var chicagoTimeZone = TZConvert.GetTimeZoneInfo("America/Chicago");
        var asiaTimeZone = TZConvert.GetTimeZoneInfo("Asia/Shanghai");

        var utcNow = DateTime.UtcNow;
        var chicagoNow = TimeZoneInfo.ConvertTimeFromUtc(utcNow, chicagoTimeZone);
        var asiaNow = TimeZoneInfo.ConvertTimeFromUtc(utcNow, asiaTimeZone);

        _logger.LogInformation("UTC: {UtcNow} Chicago: {ChicagoNow} Asia: {AsiaNow}", utcNow, chicagoNow, asiaNow);

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(nextReview: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var results = await _employeeRepository.FindAsync(o => o.DateRange(utcNow.SubtractHours(1), utcNow, "next"));
        _logger.LogInformation("Count: {Total} - UTC range", results.Total);

        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(o => o.DateRange(chicagoNow.SubtractHours(1), chicagoNow, "next", "America/Chicago"));
        _logger.LogInformation("Count: {Total} - Chicago range", results.Total);

        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(o => o.DateRange(asiaNow.SubtractHours(1), asiaNow, "next", "Asia/Shanghai"));
        _logger.LogInformation($"Count: {results.Total} - Asia range");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(o => o.DateRange(null, asiaNow, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Asia LTE");
        Assert.Single(results.Documents);

        results = await _employeeRepository.FindAsync(o => o.DateRange(null, DateTime.MaxValue, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Max date LTE with asia time zone");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(o => o.DateRange(asiaNow.SubtractHours(1), null, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Chicago (-1) GTE with asia time zone");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(o => o.DateRange(DateTime.MinValue, DateTime.MaxValue, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Min to max date range with asia time zone");
        Assert.NotNull(results);
        Assert.Single(results.Documents);
        Assert.Equal(1, results.Page);
        Assert.False(results.HasMore);
        Assert.Equal(1, results.Total);

        // No matching documents will be found.
        results = await _employeeRepository.FindAsync(o => o.DateRange(DateTime.MinValue, DateTime.MinValue, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Min to min date range with asia time zone");
        Assert.Empty(results.Documents);

        // start date won't be used but max value will.
        results = await _employeeRepository.FindAsync(o => o.DateRange(DateTime.MaxValue, DateTime.MaxValue, "next", "Asia/Shanghai").AggregationsExpression("date:next"));
        _logger.LogInformation($"Count: {results.Total} - Max to max date range with asia time zone");
        Assert.Empty(results.Documents);

        await Assert.ThrowsAsync<ArgumentNullException>(() => _employeeRepository.FindAsync(o => o.DateRange(null, null, "next", "Asia/Shanghai").AggregationsExpression("date:next")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _employeeRepository.FindAsync(o => o.DateRange(DateTime.MaxValue, DateTime.MinValue, "next", "Asia/Shanghai").AggregationsExpression("date:next")));
    }

    [Fact]
    public async Task ExistsAsync()
    {
        Assert.False(await _identityRepository.ExistsAsync(Id.Null));

        var identity = IdentityGenerator.Default;
        Assert.False(await _identityRepository.ExistsAsync(identity.Id));

        var result = await _identityRepository.AddAsync(identity, o => o.ImmediateConsistency());
        Assert.Equal(identity, result);

        Assert.True(await _identityRepository.ExistsAsync(identity.Id));
    }

    [Fact]
    public async Task ExistsWithTimeSeriesAsync()
    {
        Assert.False(await _dailyRepository.ExistsAsync(Id.Null));

        var utcNow = DateTime.UtcNow;
        var yesterdayLog = await _dailyRepository.AddAsync(LogEventGenerator.Generate(createdUtc: utcNow.AddDays(-1)), o => o.ImmediateConsistency());
        Assert.NotNull(yesterdayLog);
        Assert.NotNull(yesterdayLog.Id);

        var nowLog = await _dailyRepository.AddAsync(LogEventGenerator.Default, o => o.ImmediateConsistency());
        Assert.NotNull(nowLog);
        Assert.NotNull(nowLog.Id);

        Assert.True(await _dailyRepository.ExistsAsync(yesterdayLog.Id));
        Assert.True(await _dailyRepository.ExistsAsync(nowLog.Id));
    }

    [Fact]
    public async Task ExistsAsync_WithFieldFilter_IsStaleWithoutImmediateConsistency()
    {
        // Arrange
        var employee = await _employeeRepository.AddAsync(
            EmployeeGenerator.Generate(age: 25, employmentType: EmploymentType.FullTime),
            o => o.ImmediateConsistency());

        Assert.True(await _employeeRepository.ExistsAsync(
            q => q.Id(employee.Id).FieldEquals(e => e.EmploymentType, EmploymentType.FullTime)));
        Assert.False(await _employeeRepository.ExistsAsync(
            q => q.Id(employee.Id).FieldEquals(e => e.EmploymentType, EmploymentType.Contract)));

        // Act: update the field WITHOUT ImmediateConsistency -- the search index is stale
        employee.EmploymentType = EmploymentType.Contract;
        await _employeeRepository.SaveAsync(employee);

        // Assert: realtime GET proves the document is already updated in Elasticsearch
        var fetched = await _employeeRepository.GetByIdAsync(employee.Id);
        Assert.NotNull(fetched);
        Assert.Equal(EmploymentType.Contract, fetched.EmploymentType);

        // Assert: query-based ExistsAsync still sees the OLD value (stale search index)
        Assert.True(await _employeeRepository.ExistsAsync(
            q => q.Id(employee.Id).FieldEquals(e => e.EmploymentType, EmploymentType.FullTime)));
        Assert.False(await _employeeRepository.ExistsAsync(
            q => q.Id(employee.Id).FieldEquals(e => e.EmploymentType, EmploymentType.Contract)));
    }

    [Fact]
    public async Task ShouldNotIncludeWhenDeletedAsync()
    {
        var deletedEmployee = EmployeeGenerator.Generate(age: 20, name: "Deleted");
        deletedEmployee.IsDeleted = true;
        await _employeeRepository.AddAsync(deletedEmployee, o => o.ImmediateConsistency());

        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var employees = await _employeeRepository.GetAllByAgeAsync(20);
        Assert.Single(employees.Documents);
    }

    [Theory]
    [InlineData("age")]
    [InlineData("decimalAge")]
    public async Task CanSearchAfterAndBeforeWithMultipleSorts(string secondarySort)
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(count: 100), o => o.ImmediateConsistency());
        int pageSize = 10;

        var employeePages = new List<FindResults<Employee>>();
        string? searchAfterToken = null;
        string? searchBeforeToken = null;
        int page = 0;
        do
        {
            page++;
            var employees = await _employeeRepository.FindAsync(q => q.Sort(e => e.Name).Sort(e => e.CompanyName).SortDescending(secondarySort), o => o.SearchAfterToken(searchAfterToken!, _serializer).PageLimit(pageSize).QueryLogLevel(LogLevel.Information));
            searchBeforeToken = employees.GetSearchBeforeToken();
            searchAfterToken = employees.GetSearchAfterToken();
            if (page == 1)
            {
                Assert.Null(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }
            else if (page == 10)
            {
                Assert.NotNull(searchBeforeToken);
                Assert.Null(searchAfterToken);
            }
            else
            {
                Assert.NotNull(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }

            foreach (var employeePage in employeePages)
            {
                foreach (var employee in employees.Documents)
                {
                    bool documentExists = employeePage.Documents.Any(d => d.Id == employee.Id);
                    if (documentExists)
                        Assert.False(documentExists);
                }
            }

            employeePages.Add(employees);
            if (!employees.HasMore)
                break;
        } while (page < 20);

        Assert.Equal(10, page);
        Assert.Equal(10, employeePages.Count);

        do
        {
            page--;
            var employees = await _employeeRepository.FindAsync(q => q.Sort(e => e.Name).Sort(e => e.CompanyName).SortDescending(e => e.Age), o => o.SearchBeforeToken(searchBeforeToken!, _serializer).PageLimit(pageSize).QueryLogLevel(LogLevel.Information));
            searchBeforeToken = employees.GetSearchBeforeToken();
            searchAfterToken = employees.GetSearchAfterToken();
            if (page == 1)
            {
                Assert.Null(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }
            else if (page == 10)
            {
                Assert.NotNull(searchBeforeToken);
                Assert.Null(searchAfterToken);
            }
            else
            {
                Assert.NotNull(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }

            var matchingPage = employeePages[page - 1];
            for (int i = 0; i < pageSize; i++)
                Assert.Equal(matchingPage.Documents.ToArray()[i].Id, employees.Documents.ToArray()[i].Id);
        } while (page > 1);
    }

    [Fact]
    public async Task CanSearchAfterAndBeforeWithSortExpression()
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.GenerateEmployees(count: 100), o => o.ImmediateConsistency());
        int pageSize = 10;

        var employeePages = new List<FindResults<Employee>>();
        string? searchAfterToken = null;
        string? searchBeforeToken = null;
        int page = 0;
        do
        {
            page++;
            var employees = await _employeeRepository.FindAsync(q => q.SortExpression("name companyname -age"), o => o.SearchAfterToken(searchAfterToken!, _serializer).PageLimit(pageSize).QueryLogLevel(LogLevel.Information));
            searchBeforeToken = employees.GetSearchBeforeToken();
            searchAfterToken = employees.GetSearchAfterToken();
            if (page == 1)
            {
                Assert.Null(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }
            else if (page == 10)
            {
                Assert.NotNull(searchBeforeToken);
                Assert.Null(searchAfterToken);
            }
            else
            {
                Assert.NotNull(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }

            foreach (var employeePage in employeePages)
            {
                foreach (var employee in employees.Documents)
                {
                    bool documentExists = employeePage.Documents.Any(d => d.Id == employee.Id);
                    if (documentExists)
                        Assert.False(documentExists);
                }
            }

            employeePages.Add(employees);
            if (!employees.HasMore)
                break;
        } while (page < 20);

        Assert.Equal(10, page);
        Assert.Equal(10, employeePages.Count);

        do
        {
            page--;
            var employees = await _employeeRepository.FindAsync(q => q.SortExpression("name companyname -age"), o => o.SearchBeforeToken(searchBeforeToken!, _serializer).PageLimit(pageSize).QueryLogLevel(LogLevel.Information));
            searchBeforeToken = employees.GetSearchBeforeToken();
            searchAfterToken = employees.GetSearchAfterToken();
            if (page == 1)
            {
                Assert.Null(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }
            else if (page == 10)
            {
                Assert.NotNull(searchBeforeToken);
                Assert.Null(searchAfterToken);
            }
            else
            {
                Assert.NotNull(searchBeforeToken);
                Assert.NotNull(searchAfterToken);
            }

            var matchingPage = employeePages[page - 1];
            for (int i = 0; i < pageSize; i++)
                Assert.Equal(matchingPage.Documents.ToArray()[i].Id, employees.Documents.ToArray()[i].Id);
        } while (page > 1);
    }

    [Fact]
    public async Task SearchShouldNotReturnDeletedDocumentsAsync()
    {
        var employee = EmployeeGenerator.Generate(age: 20, name: "Deleted");
        employee = await _employeeRepository.AddAsync(employee, o => o.ImmediateConsistency());

        var employees = await _employeeRepository.GetAllByAgeAsync(20);
        Assert.Equal(1, employees.Total);

        employee.IsDeleted = true;
        await _employeeRepository.SaveAsync(employee, o => o.Consistency(Consistency.Eventual));
        employees = await _employeeRepository.GetAllByAgeAsync(20);
        Assert.Equal(0, employees.Total);

        Assert.Null(await _employeeRepository.GetByIdAsync(employee.Id));
        var employeeById = await _employeeRepository.GetByIdAsync(employee.Id, o => o.IncludeSoftDeletes());
        Assert.NotNull(employeeById);
        Assert.True(employeeById.IsDeleted);

        Assert.Empty(await _employeeRepository.GetByIdsAsync(new[] { employee.Id }));
        Assert.Single(await _employeeRepository.GetByIdsAsync(new[] { employee.Id }, o => o.IncludeSoftDeletes()));

        Assert.False(await _employeeRepository.ExistsAsync(employee.Id));
        Assert.True(await _employeeRepository.ExistsAsync(employee.Id, o => o.IncludeSoftDeletes()));
    }

    [Fact]
    public async Task ExistsAsync_WithSoftDeletedDocument_IsRealTimeWithoutRefresh()
    {
        // Arrange
        var active = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 30), o => o.ImmediateConsistency());
        Assert.NotNull(active.Id);

        // Act/Assert
        Assert.True(await _employeeRepository.ExistsAsync(active.Id));

        // Arrange
        active.IsDeleted = true;
        await _employeeRepository.SaveAsync(active, o => o.Consistency(Consistency.Eventual));

        // Act/Assert
        Assert.False(await _employeeRepository.ExistsAsync(active.Id));
        Assert.True(await _employeeRepository.ExistsAsync(active.Id, o => o.IncludeSoftDeletes()));
        Assert.True(await _employeeRepository.ExistsAsync(active.Id, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly)));

        // Arrange
        var active2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 25), o => o.ImmediateConsistency());

        // Act/Assert
        Assert.False(await _employeeRepository.ExistsAsync(active2.Id, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly)));
        Assert.True(await _employeeRepository.ExistsAsync(active2.Id));
    }

    [Fact]
    public async Task GetByIdAsync_WithDeletedOnlyMode_ReturnsOnlyDeletedDocuments()
    {
        // Arrange
        var active = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 30), o => o.ImmediateConsistency());
        var deleted = EmployeeGenerator.Generate(age: 40);
        deleted.IsDeleted = true;
        deleted = await _employeeRepository.AddAsync(deleted, o => o.ImmediateConsistency());

        // Act/Assert: default (ActiveOnly) mode returns active, hides deleted
        Assert.NotNull(await _employeeRepository.GetByIdAsync(active.Id));
        Assert.Null(await _employeeRepository.GetByIdAsync(deleted.Id));

        // Act/Assert: All mode returns both
        Assert.NotNull(await _employeeRepository.GetByIdAsync(active.Id, o => o.IncludeSoftDeletes()));
        Assert.NotNull(await _employeeRepository.GetByIdAsync(deleted.Id, o => o.IncludeSoftDeletes()));

        // Act/Assert: DeletedOnly mode returns only the deleted document
        Assert.Null(await _employeeRepository.GetByIdAsync(active.Id, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly)));
        Assert.NotNull(await _employeeRepository.GetByIdAsync(deleted.Id, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly)));
    }

    [Fact]
    public async Task GetByIdsAsync_WithDeletedOnlyMode_ReturnsOnlyDeletedDocuments()
    {
        // Arrange
        var active = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 30), o => o.ImmediateConsistency());
        var deleted = EmployeeGenerator.Generate(age: 40);
        deleted.IsDeleted = true;
        deleted = await _employeeRepository.AddAsync(deleted, o => o.ImmediateConsistency());
        var ids = new[] { active.Id, deleted.Id };

        // Act/Assert: default (ActiveOnly) mode returns only active
        var results = await _employeeRepository.GetByIdsAsync(ids);
        Assert.Single(results);
        Assert.Equal(active.Id, results.Single().Id);

        // Act/Assert: All mode returns both
        results = await _employeeRepository.GetByIdsAsync(ids, o => o.IncludeSoftDeletes());
        Assert.Equal(2, results.Count);

        // Act/Assert: DeletedOnly mode returns only the deleted document
        results = await _employeeRepository.GetByIdsAsync(ids, o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly));
        Assert.Single(results);
        Assert.Equal(deleted.Id, results.Single().Id);
    }

    [Theory]
    [InlineData("Include")]
    [InlineData("Exclude")]
    [InlineData("IncludeMask")]
    [InlineData("ExcludeMask")]
    public async Task GetByIdAsync_WithProjectionWithoutIsDeleted_HonorsSoftDeleteMode(string projection)
    {
        // Arrange
        var employee = EmployeeGenerator.Default;
        employee.IsDeleted = true;
        await _employeeRepository.AddAsync(employee, o => o.ImmediateConsistency());
        ICommandOptions<Employee> Project(ICommandOptions<Employee> o) => projection switch
        {
            "Include" => o.Include(e => e.Name),
            "Exclude" => o.Exclude(e => e.IsDeleted),
            "IncludeMask" => o.IncludeMask("name"),
            _ => o.ExcludeMask("isDeleted")
        };

        // Act
        var active = await _employeeRepository.GetByIdAsync(employee.Id, o => Project(o));
        var activeByIds = await _employeeRepository.GetByIdsAsync(new Ids(employee.Id), o => Project(o));
        var deleted = await _employeeRepository.GetByIdAsync(employee.Id, o => Project(o).SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly));

        // Assert
        Assert.Null(active);
        Assert.Empty(activeByIds);
        Assert.Equal(employee.Name, deleted?.Name);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindOneAsync_WithSoftDeletedDocumentUnderCacheKey_DoesNotReturnIt(bool projected)
    {
        // Arrange: the repository override also caches saved documents by email address.
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.ImmediateConsistency());
        string cacheKey = $"email:{employee.EmailAddress!.ToLowerInvariant()}";
        employee.IsDeleted = true;
        await _employeeRepository.SaveAsync(employee, o => projected ? o.ImmediateConsistency() : o.Cache().ImmediateConsistency());
        if (projected)
            await _employeeRepository.FindOneAsync(q => q.Id(employee.Id).Include(e => e.Name), o => o.Cache(cacheKey).IncludeSoftDeletes());

        // Act
        var deleted = await _employeeRepository.FindOneAsync(q => q.Id(employee.Id), o => o.ReadCache().CacheKey(cacheKey).IncludeSoftDeletes());
        var active = await _employeeRepository.GetByEmailAddressAsync(employee.EmailAddress);

        // Assert
        Assert.Equal(employee.Name, deleted.Document?.Name);
        Assert.Null(active.Document);
    }

    [Fact]
    public async Task ExistsAsync_WithNonExistentIdOnSoftDeleteModel_ReturnsFalse()
    {
        // Arrange/Act/Assert
        Assert.False(await _employeeRepository.ExistsAsync("non-existent-id-12345"));
        Assert.False(await _employeeRepository.ExistsAsync("non-existent-id-12345", o => o.IncludeSoftDeletes()));
        Assert.False(await _employeeRepository.ExistsAsync("non-existent-id-12345", o => o.SoftDeleteMode(SoftDeleteQueryMode.DeletedOnly)));
    }

    [Fact]
    public async Task OnlyIdsShouldNotReturnDocuments()
    {
        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var results = await _employeeRepository.FindAsAsync<Identity>(o => o.OnlyIds());
        Assert.Empty(results.Documents);
        Assert.Null(results.Hits.First().Document);
        Assert.NotNull(results.Hits.First().Id);
    }

    private sealed class RoutedLogEventRepository : DailyLogEventRepository
    {
        public RoutedLogEventRepository(MyAppElasticConfiguration configuration) : base(configuration)
        {
            GetParentIdFunc = log => log.CompanyId;
        }
    }

    private static string GenerateLogId(int year)
    {
        return ObjectId.GenerateNewId(new DateTime(year, 1, 1, 0, 0, 0, DateTimeKind.Utc)).ToString();
    }

    private Task<LogEvent> AddOutOfSyncLogAsync(int idYear)
    {
        return _dailyRepository.AddAsync(LogEventGenerator.Generate(GenerateLogId(idYear), createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
    }

    private async Task<List<LogEvent>> AddOutOfSyncLogsAsync(int count)
    {
        var logs = Enumerable.Range(0, count)
            .Select(_ => LogEventGenerator.Generate(GenerateLogId(2000), createdUtc: DateTime.UtcNow))
            .ToList();
        await _dailyRepository.AddAsync(logs, o => o.ImmediateConsistency());
        return logs;
    }

    private async Task CreateUnavailableIndexAsync(string index, string alias)
    {
        // No node matches the allocation rule, so the primary shard stays unassigned and nothing can be read from the index.
        var response = await _client.Indices.CreateAsync(index, i => i
            .Settings(s => s.NumberOfShards(1).NumberOfReplicas(0).AddOtherSetting("index.routing.allocation.require._name", "none"))
            .Aliases(a => a.Add(alias, _ => { }))
            .WaitForActiveShards(0), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }

    private async Task CloseIndexAsync(string index)
    {
        var response = await _client.Indices.CloseAsync(index, TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
    }
}
