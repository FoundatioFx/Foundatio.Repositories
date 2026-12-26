using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Exceptionless.DateTimeExtensions;
using Foundatio.Parsers;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Xunit;
using FieldQueryValidationException = Foundatio.Repositories.Exceptions.QueryValidationException;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;
using ParserQueryValidationException = Foundatio.Parsers.LuceneQueries.QueryValidationException;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class QueryTests : ElasticRepositoryTestBase
{
    private readonly ILogEventRepository _dailyRepository;
    private readonly ILogEventRepository _dailyWithCompanyDefaultExcludeRepository;
    private readonly ILogEventRepository _dailyWithRequiredCompanyRepository;
    private readonly ILogEventRepository _dailyWithRequiredCompanyAndDefaultExcludeRepository;
    private readonly IEmployeeRepository _employeeRepository;

    public QueryTests(ITestOutputHelper output) : base(output)
    {
        _dailyRepository = new DailyLogEventRepository(_configuration);
        _dailyWithCompanyDefaultExcludeRepository = new DailyLogEventWithCompanyDefaultExcludeRepository(_configuration);
        _dailyWithRequiredCompanyRepository = new DailyLogEventWithRequiredCompanyRepository(_configuration);
        _dailyWithRequiredCompanyAndDefaultExcludeRepository = new DailyLogEventWithRequiredCompanyAndDefaultExcludeRepository(_configuration);
        _employeeRepository = new EmployeeRepository(_configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task GetByAgeAsync()
    {
        var employee19 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19), o => o.ImmediateConsistency());
        var employee20 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var results = await _employeeRepository.GetAllByAgeAsync(employee19.Age);
        Assert.Equal(1, results.Total);
        Assert.Equal(employee19, results.Documents.First());

        results = await _employeeRepository.GetAllByAgeAsync(employee20.Age);
        Assert.Equal(1, results.Total);
        Assert.Equal(employee20, results.Documents.First());
    }

    [Fact]
    public async Task GetByCompanyAsync()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19, companyId: EmployeeGenerator.DefaultCompanyId), o => o.ImmediateConsistency());
        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20, name: "Eric J. Smith", employmentType: EmploymentType.Contract), o => o.ImmediateConsistency());

        var results = await _employeeRepository.GetAllByCompanyAsync(employee1.CompanyId);
        Assert.Equal(1, results.Total);
        Assert.Equal(employee1, results.Documents.First());

        results = await _employeeRepository.GetAllByCompanyAsync(employee2.CompanyId);
        Assert.Equal(1, results.Total);
        Assert.Equal(employee2, results.Documents.First());

        results = await _employeeRepository.GetAllByCompaniesWithFieldEqualsAsync(new string[] { employee1.CompanyId });
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.GetAllByCompaniesWithFieldEqualsAsync(new string[] { employee1.CompanyId, employee2.CompanyId });
        Assert.Equal(2, results.Total);

        Assert.Equal(1, await _employeeRepository.GetCountByCompanyAsync(employee1.CompanyId));
        await _employeeRepository.RemoveAsync(employee1, o => o.Cache().ImmediateConsistency());

        var result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.Age, 12));
        Assert.Empty(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.Name, "Eric J. Smith"));
        Assert.Single(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.Name, "Eric"));
        Assert.Empty(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.EmploymentType, EmploymentType.Contract));
        Assert.Single(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.EmploymentType, EmploymentType.Contract, EmploymentType.FullTime));
        Assert.Single(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.EmploymentType, new[] { EmploymentType.Contract, EmploymentType.FullTime }));
        Assert.Single(result.Documents);

        result = await _employeeRepository.FindAsync(q => q.FieldCondition(e => e.Name, ComparisonOperator.Contains, "Eric"));
        Assert.Single(result.Documents);

        var query = new RepositoryQuery<Employee>();
        query.FieldEquals(e => e.Age, 12);
        result = await _employeeRepository.FindAsync(q => query);
        Assert.Empty(result.Documents);

        Assert.Equal(1, await _employeeRepository.CountAsync());
        Assert.Equal(0, await _employeeRepository.GetCountByCompanyAsync(employee1.CompanyId));

        employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19, companyId: EmployeeGenerator.DefaultCompanyId), o => o.ImmediateConsistency());

        query = new RepositoryQuery<Employee>();
        query.FieldEquals(e => e.Name, (object?)null);
        result = await _employeeRepository.FindAsync(q => query);
        Assert.Single(result.Documents);
        Assert.Null(result.Documents.Single().Name);

        query = new RepositoryQuery<Employee>();
        query.FieldEmpty(e => e.Name);
        result = await _employeeRepository.FindAsync(q => query);
        Assert.Single(result.Documents);
        Assert.Null(result.Documents.Single().Name);

        query = new RepositoryQuery<Employee>();
        query.FieldNotEquals(e => e.Name, (object?)null);
        result = await _employeeRepository.FindAsync(q => query);
        Assert.Single(result.Documents);
        Assert.NotNull(result.Documents.Single().Name);

        query = new RepositoryQuery<Employee>();
        query.FieldHasValue(e => e.Name);
        result = await _employeeRepository.FindAsync(q => query);
        Assert.Single(result.Documents);
        Assert.NotNull(result.Documents.Single().Name);
    }

    [Fact]
    public async Task FieldConditionContainsNull_WithNullValue_BehavesAsIsEmpty()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 19, name: "Eric J. Smith"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldCondition(e => e.Name, ComparisonOperator.Contains, (object?)null));

        // Assert — null Contains rewrites to IsEmpty, so finds the employee without a name
        Assert.Single(result.Documents);
        Assert.Null(result.Documents.Single().Name);
    }

    [Fact]
    public async Task FieldConditionNotContainsNull_WithNullValue_BehavesAsHasValue()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 19, name: "Eric J. Smith"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldCondition(e => e.Name, ComparisonOperator.NotContains, (object?)null));

        // Assert — null NotContains rewrites to HasValue, so finds the employee with a name
        Assert.Single(result.Documents);
        Assert.NotNull(result.Documents.Single().Name);
    }

    [Fact]
    public async Task GetByMissingFieldAsync()
    {
        var employee1 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyId: EmployeeGenerator.DefaultCompanyId), o => o.ImmediateConsistency());
        var employee2 = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "Acme", name: "blake", companyId: EmployeeGenerator.DefaultCompanyId), o => o.ImmediateConsistency());

        // non analyzed field
        var results = await _employeeRepository.GetNumberOfEmployeesWithMissingCompanyName(employee1.CompanyId);
        Assert.Equal(1, results.Total);

        // analyzed field
        results = await _employeeRepository.GetNumberOfEmployeesWithMissingName(employee1.CompanyId);
        Assert.Equal(1, results.Total);
    }

    [Fact]
    public async Task GetByCompanyWithIncludedFields()
    {
        Log.SetLogLevel<DailyLogEventRepository>(LogLevel.Warning);
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency().QueryLogLevel(LogLevel.Warning));
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.Company(log.CompanyId), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        Assert.Equal(log, results.Documents.First());

        results = await _dailyRepository.FindAsync(q => q.Company(log.CompanyId).Include(e => e.Id).Include(l => l.CreatedUtc));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
    }

    [Fact]
    public async Task GetByCompanyWithIncludeMask()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.Company(log.CompanyId));
        Assert.Single(results.Documents);
        Assert.Equal(log, results.Documents.First());

        results = await _dailyRepository.FindAsync(q => q.Company(log.CompanyId).IncludeMask("iD,Createdutc"), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
    }

    [Fact]
    public async Task CanHandleIncludeWithWrongCasing()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.IncludeMask("meTa(sTuFf)  ,  CreaTedUtc"), o => o.Include(e => e.Id).QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);

        results = await _dailyRepository.FindAsync(q => q.Include(e => e.Id).Include("createdUtc"), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
    }

    [Fact]
    public async Task CanHandleExcludeWithWrongCasing()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.Exclude("CreatedUtc"));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(log.CompanyId, companyLog.CompanyId);
        Assert.Equal(log.Message, companyLog.Message);

        results = await _dailyRepository.FindAsync(q => q.Exclude("createdUtc"));
        Assert.Single(results.Documents);
        companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(log.CompanyId, companyLog.CompanyId);
        Assert.Equal(log.Message, companyLog.Message);
    }

    [Fact]
    public async Task CanHandleIncludeAndExclude()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc"), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);
    }

    [Fact]
    public async Task CanHandleIncludeAndExcludeOnGetById()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var companyLog = await _dailyRepository.GetByIdAsync(log.Id, o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc"));
        Assert.NotNull(companyLog);
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);
    }

    [Fact]
    public async Task CanHandleIncludeAndExcludeOnGetByIdWithCaching()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        Assert.Equal(1, _cache.Misses);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key));

        const string cacheKey = "company:1234567890";
        var companyLog = await _dailyRepository.GetByIdAsync(log.Id, o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc").Cache(cacheKey));
        Assert.NotNull(companyLog);
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);

        Assert.Equal(2, _cache.Misses);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key), c => Assert.Equal($"LogEvent:{cacheKey}", c.Key));

        // Ensure cache hit by cache key.
        companyLog = await _dailyRepository.GetByIdAsync(log.Id, o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc").Cache(cacheKey));
        Assert.NotNull(companyLog);
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);

        Assert.Equal(2, _cache.Misses);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key), c => Assert.Equal($"LogEvent:{cacheKey}", c.Key));
    }

    [Fact]
    public async Task CanHandleIncludeAndExcludeOnGetByIds()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.GetByIdsAsync([log.Id], o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc"));
        Assert.Single(results);
        var companyLog = results.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);
    }

    [Fact]
    public async Task CanHandleIncludeAndExcludeOnGetByIdsWithCaching()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", stuff: "stuff"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        Assert.Equal(1, _cache.Misses);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(1, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key));

        const string cacheKey = "company:1234567890";
        var results = await _dailyRepository.GetByIdsAsync([log.Id], o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc").Cache(cacheKey));
        Assert.Single(results);
        var companyLog = results.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);

        Assert.Equal(2, _cache.Misses);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key), c => Assert.Equal($"LogEvent:{cacheKey}", c.Key));

        // Ensure cache hit by cache key.
        results = await _dailyRepository.GetByIdsAsync([log.Id], o => o.QueryLogLevel(LogLevel.Warning).Exclude(e => e.Date).Include(e => e.Id).Include("createdUtc").Cache(cacheKey));
        Assert.Single(results);
        companyLog = results.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
        Assert.Equal(default, companyLog.Date);
        Assert.Null(companyLog.Message);
        Assert.Null(companyLog.CompanyId);
        Assert.Null(companyLog.Meta);

        Assert.Equal(2, _cache.Misses);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Writes);
        Assert.Collection(_cache.Items, c => Assert.StartsWith("alias:daily-logevents-", c.Key), c => Assert.Equal($"LogEvent:{cacheKey}", c.Key));
    }

    [Fact]
    public async Task GetByCompanyWithIncludeWillOverrideDefaultExclude()
    {
        var log = await _dailyWithCompanyDefaultExcludeRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyWithCompanyDefaultExcludeRepository.FindAsync(q => q.Include(e => e.CompanyId), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.Single();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.NotNull(companyLog.CompanyId);

        results = await _dailyWithCompanyDefaultExcludeRepository.FindAsync(q => q.Company(log.CompanyId), o => o.Include(e => e.CompanyId).QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        companyLog = results.Documents.Single();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.NotNull(companyLog.CompanyId);

        results = await _dailyWithCompanyDefaultExcludeRepository.FindAsync(q => q.Company(log.CompanyId), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        companyLog = results.Documents.Single();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Null(companyLog.CompanyId);
    }

    [Fact]
    public async Task GetByCompanyWithExcludeMask()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.FindAsync(q => q.ExcludeMask("CREATEDUtc"), o => o.ExcludeMask("MessAge").QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        var companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);

        results = await _dailyRepository.FindAsync(q => q.Company(log.CompanyId).ExcludeMask("Createdutc"), o => o.QueryLogLevel(LogLevel.Warning));
        Assert.Single(results.Documents);
        companyLog = results.Documents.First();
        Assert.Equal(log.Id, companyLog.Id);
        Assert.Equal(log.CreatedUtc, companyLog.CreatedUtc);
    }

    [Fact]
    public async Task GetByCreatedDate()
    {
        var log = await _dailyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test", createdUtc: DateTime.UtcNow), o => o.ImmediateConsistency());
        Assert.NotNull(log);
        Assert.NotNull(log.Id);

        var results = await _dailyRepository.GetByDateRange(DateTime.UtcNow.SubtractDays(1), DateTime.UtcNow.AddDays(1));
        Assert.Equal(log, results.Documents.Single());

        results = await _dailyRepository.GetByDateRange(DateTime.UtcNow.SubtractDays(1), DateTime.MaxValue);
        Assert.Equal(log, results.Documents.Single());

        results = await _dailyRepository.GetByDateRange(DateTime.MinValue, DateTime.UtcNow.AddDays(1));
        Assert.Equal(log, results.Documents.Single());

        results = await _dailyRepository.GetByDateRange(DateTime.MinValue, DateTime.MaxValue);
        Assert.Equal(log, results.Documents.Single());

        results = await _dailyRepository.GetByDateRange(DateTime.UtcNow.AddDays(1), DateTime.MaxValue);
        Assert.Empty(results.Documents);
    }

    [Fact]
    public async Task GetAgeByFilter()
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19, companyId: EmployeeGenerator.DefaultCompanyId), o => o.ImmediateConsistency());
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:19"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Age == 19));

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:>18 AND age:<=19"));
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:[18..19]"));
        Assert.Equal(1, results.Total);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:>19"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Age > 19));

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:<19"));
        Assert.Equal(0, results.Total);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("_missing_:age"));
        Assert.Equal(0, results.Total);

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("_exists_:age"));
        Assert.Equal(2, results.Total);
    }

    [Fact]
    public async Task GetWithNoField()
    {
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 19, companyId: EmployeeGenerator.DefaultCompanyId, name: "Blake Niemyjski"), o => o.ImmediateConsistency());

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression("blake"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == "Blake Niemyjski"));
    }

    /// <summary>
    /// Name field is Analyzed
    /// </summary>
    [Fact]
    public async Task GetNameByFilter()
    {
        var employeeEric = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Eric J. Smith"), o => o.ImmediateConsistency());
        var employeeBlake = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake Niemyjski"), o => o.ImmediateConsistency());

        var results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:blake"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == employeeBlake.Name));

        results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:\"Blake Niemyjski\""));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == employeeBlake.Name));

        results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:Niemy* name:eric"));
        Assert.Equal(2, results.Total);

        results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:J*"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == employeeEric.Name));

        await Assert.ThrowsAsync<ParserQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.SearchExpression("name:"));
        });

        // In this example we want to search a quoted string (E.G., GET /url).
        results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:\"Blake /profile.url\""));
        Assert.Equal(0, results.Total);
    }

    /// <summary>
    /// Company field is NotAnalyzed
    /// </summary>
    [Fact]
    public async Task GetCompanyByFilter()
    {
        var employeeEric = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Eric J. Smith", companyName: "Exceptionless Test Company"), o => o.ImmediateConsistency());
        var employeeBlake = await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Blake Niemyjski", companyName: "Exceptionless"), o => o.ImmediateConsistency());

        Log.SetLogLevel<EmployeeRepository>(LogLevel.Trace);

        var results = await _employeeRepository.FindAsync(q => q.FilterExpression("companyName:Exceptionless"));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == employeeBlake.Name));

        results = await _employeeRepository.FindAsync(q => q.FilterExpression("companyName:\"Exceptionless\""));
        Assert.Equal(1, results.Total);
        Assert.True(results.Documents.All(d => d.Name == employeeBlake.Name));

        results = await _employeeRepository.FindAsync(q => q.SearchExpression("companyName:e*"));
        Assert.Equal(0, results.Total);

        await Assert.ThrowsAsync<ParserQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.SearchExpression("companyName:"));
        });
    }

    [Fact]
    public async Task GetByEmailAddressFilter()
    {
        var findResult = await _employeeRepository.GetByEmailAddressAsync(EmployeeGenerator.Default.EmailAddress!);
        Assert.Null(findResult.Document);
        Assert.Equal(1, _cache.Writes);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(0, _cache.Hits);
        Assert.Equal(2, _cache.Misses); // one for soft deleted ids

        // missing value should be cached
        findResult = await _employeeRepository.GetByEmailAddressAsync(EmployeeGenerator.Default.EmailAddress!);
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel == LogLevel.Error);
        Assert.Null(findResult.Document);
        Assert.Equal(1, _cache.Writes);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var employee = await _employeeRepository.AddAsync(EmployeeGenerator.Default, o => o.Cache());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);
        Assert.NotNull(employee.EmailAddress);
        Assert.Equal(3, _cache.Writes);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        await _employeeRepository.SaveAsync(employee, o => o.Cache());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(1, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        Assert.Equal(employee, await _employeeRepository.GetByIdAsync(employee.Id, o => o.Cache()));
        Assert.Equal(2, _cache.Count);
        Assert.Equal(2, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        var idsResult = await _employeeRepository.GetByIdsAsync(new[] { employee.Id }, o => o.Cache());
        Assert.Equal(employee, idsResult.Single());
        Assert.Equal(2, _cache.Count);
        Assert.Equal(3, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        findResult = await _employeeRepository.GetByEmailAddressAsync(employee.EmailAddress);
        Assert.Equal(employee, findResult.Document);
        Assert.Equal(2, _cache.Count);
        Assert.Equal(4, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        await _employeeRepository.InvalidateCacheAsync(employee);
        Assert.Equal(0, _cache.Count);
        Assert.Equal(4, _cache.Hits);
        Assert.Equal(2, _cache.Misses);

        findResult = await _employeeRepository.GetByEmailAddressAsync(employee.EmailAddress);
        Assert.Null(findResult.Document);
        Assert.Equal(1, _cache.Count);
        Assert.Equal(4, _cache.Hits);
        Assert.Equal(4, _cache.Misses);
    }

    [Fact]
    public async Task FindAsync_WithIncludesAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId).Include(e => e.Id).Include(l => l.CreatedUtc));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithIncludeMaskAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId).IncludeMask("id,createdUtc"));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithExcludesAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId).Exclude(e => e.Message));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.Value, result.Value);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithNoFieldRestrictions_DoesNotInjectRequiredField()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId));

        // Assert
        Assert.Single(results.Documents);
        Assert.Equal(log, results.Documents.First());
    }

    [Fact]
    public async Task GetByIdAsync_WithIncludesAndRequiredField_ReturnsRequiredFieldInResult()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var result = await _dailyWithRequiredCompanyRepository.GetByIdAsync(log.Id, o => o.Include(e => e.Id).Include(e => e.CreatedUtc));

        // Assert
        Assert.NotNull(result);
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task GetByIdAsync_WithExcludesAndRequiredField_ReturnsRequiredFieldInResult()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var result = await _dailyWithRequiredCompanyRepository.GetByIdAsync(log.Id, o => o.Exclude(e => e.Message));

        // Assert
        Assert.NotNull(result);
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.Value, result.Value);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task GetByIdsAsync_WithIncludesAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.GetByIdsAsync([log.Id], o => o.Include(e => e.Id).Include(e => e.CreatedUtc));

        // Assert
        Assert.Single(results);
        var result = results.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task GetByIdsAsync_WithExcludesAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.GetByIdsAsync([log.Id], o => o.Exclude(e => e.Message));

        // Assert
        Assert.Single(results);
        var result = results.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.Value, result.Value);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithIncludesAndDefaultExclude_ReturnsRequiredFieldOverExclude()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.FindAsync(q => q.Company(log.CompanyId).Include(e => e.Id).Include(e => e.CreatedUtc));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithOptionsIncludesAndRequiredField_ReturnsRequiredFieldInResults()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId), o => o.Include(e => e.Id).Include(e => e.CreatedUtc));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task GetByIdAsync_WithIncludeMaskAndRequiredField_ReturnsRequiredFieldInResult()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var result = await _dailyWithRequiredCompanyRepository.GetByIdAsync(log.Id, o => o.IncludeMask("id,createdUtc"));

        // Assert
        Assert.NotNull(result);
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithExcludeOfRequiredField_IncludesRequiredFieldAnyway()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.FindAsync(q => q.Company(log.CompanyId).Exclude(e => e.CompanyId).Include(e => e.Id));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
    }

    [Fact]
    public async Task GetByIdAsync_WithExcludeOfRequiredField_IncludesRequiredFieldAnyway()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var result = await _dailyWithRequiredCompanyRepository.GetByIdAsync(log.Id, o => o.Exclude(e => e.CompanyId).Include(e => e.Id));

        // Assert
        Assert.NotNull(result);
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
    }

    [Fact]
    public async Task FindAsync_WithQueryIncludesAndRequiredField_ReturnsRequiredFieldViaQueryMethod()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyRepository.GetPartialByCompanyAsync(log.CompanyId);

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task GetByIdAsync_WithExcludeMaskAndRequiredField_ReturnsRequiredFieldInResult()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var result = await _dailyWithRequiredCompanyRepository.GetByIdAsync(log.Id, o => o.ExcludeMask("message"));

        // Assert
        Assert.NotNull(result);
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.Value, result.Value);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithOnlyDefaultExcludes_ReturnsAllFieldsExceptDefaultExclude()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.FindAsync(q => q.Company(log.CompanyId));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FindAsync_WithDefaultExcludesAndCallerIncludes_InjectsRequiredField()
    {
        // Arrange
        var log = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.AddAsync(LogEventGenerator.Generate(companyId: "1234567890", message: "test"), o => o.ImmediateConsistency());

        // Act
        var results = await _dailyWithRequiredCompanyAndDefaultExcludeRepository.FindAsync(q => q.Company(log.CompanyId).Include(e => e.Id).Include(e => e.CreatedUtc));

        // Assert
        Assert.Single(results.Documents);
        var result = results.Documents.First();
        Assert.Equal(log.Id, result.Id);
        Assert.Equal(log.CreatedUtc, result.CreatedUtc);
        Assert.Equal(log.CompanyId, result.CompanyId);
        Assert.Null(result.Message);
    }

    [Fact]
    public async Task FieldAnd_AtTopLevel_RequiresAllConditions()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 25, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 30, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldAnd(g => g
            .FieldEquals(f => f.CompanyName, "Acme")
            .FieldEquals(f => f.Age, 25)
        ));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Acme", result.Documents.First().CompanyName);
        Assert.Equal(25, result.Documents.First().Age);
    }

    [Fact]
    public async Task FieldConditionIf_WithFuncConditionReturnsFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        string? nullValue = null;
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEqualsIf(e => e.CompanyName, nullValue, condition: v => v is not null));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldConditionIf_WithFuncCondition_AppliesWhenFuncReturnsTrue()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEqualsIf(e => e.CompanyName, "Acme", condition: v => !String.IsNullOrEmpty(v?.ToString())));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Acme", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldContainsIf_WhenConditionFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric J. Smith"),
            EmployeeGenerator.Generate(name: "Blake Niemyjski")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldContainsIf(e => e.Name, "Eric", false));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldContains_OnKeywordField_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "Exceptionless"), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldContains(e => e.CompanyName, "Exception"));
        });

        Assert.Contains("non-analyzed", ex.Message);
        Assert.Contains("FieldEquals", ex.Message);
    }

    [Fact]
    public async Task FieldContains_WithMultipleTokens_MatchesAllTokensOrderIndependent()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric J. Smith"),
            EmployeeGenerator.Generate(name: "Blake Niemyjski")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldContains(e => e.Name, "Smith Eric"));

        // Assert
        Assert.Single(result.Documents);
        Assert.Equal("Eric J. Smith", result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldContains_WithPartialToken_DoesNotMatch()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(name: "Eric J. Smith"), o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldContains(e => e.Name, "Er"));

        // Assert
        Assert.Empty(result.Documents);
    }

    [Fact]
    public async Task FieldContains_WithSingleToken_MatchesAnalyzedField()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric J. Smith"),
            EmployeeGenerator.Generate(name: "Blake Niemyjski")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldContains(e => e.Name, "Eric"));

        // Assert
        Assert.Single(result.Documents);
        Assert.Equal("Eric J. Smith", result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldEmptyIf_WhenConditionFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldEmptyIf(e => e.Name, false));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldEmptyIf_WhenConditionTrue_FiltersToDocumentsWithoutValue()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldEmptyIf(e => e.Name, true));

        // Assert
        Assert.Single(result.Documents);
        Assert.Null(result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldEqualsIf_WhenConditionFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEqualsIf(e => e.CompanyName, "Acme", false));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldEqualsIf_WhenConditionTrue_FiltersDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEqualsIf(e => e.CompanyName, "Acme", true));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Acme", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldEquals_OnAnalyzedFieldWithKeyword_ResolvesToKeyword()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric"),
            EmployeeGenerator.Generate(name: "Blake"),
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEquals(e => e.Name, "Eric"));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Eric", result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldEquals_OnAnalyzedFieldWithNoKeyword_ThrowsQueryValidationException()
    {
        // Arrange
        var employee = EmployeeGenerator.Generate(name: "Eric");
        employee.PhoneNumbers = [new PhoneInfo { Number = "555-1234" }];
        await _employeeRepository.AddAsync(employee, o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q
                .FieldEquals(e => e.PhoneNumbers[0].Number, "555-1234"));
        });

        Assert.Contains("analyzed text field", ex.Message);
        Assert.Contains(".keyword", ex.Message);
    }

    [Fact]
    public async Task FieldEquals_OnIsDeletedFalseWithActiveOnlyMode_DoesNotThrow()
    {
        // Arrange — isDeleted=false with ActiveOnly is redundant but not contradictory
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEquals(e => e.IsDeleted, false));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldEquals_OnIsDeletedWithActiveOnlyMode_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.IsDeleted, true));
        });

        Assert.Contains("isDeleted", ex.Message);
        Assert.Contains("ActiveOnly", ex.Message);
        Assert.Contains("IncludeSoftDeletes", ex.Message);
    }

    [Fact]
    public async Task FieldEquals_OnIsDeletedWithSoftDeleteModeAll_DoesNotThrow()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldEquals(e => e.IsDeleted, false),
            o => o.SoftDeleteMode(SoftDeleteQueryMode.All));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldGreaterThanIf_WhenConditionFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThanIf(e => e.Age, 18, false));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldGreaterThanIf_WhenConditionTrue_FiltersDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThanIf(e => e.Age, 18, true));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldGreaterThanOrEqual_WithDouble_ReturnsMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThanOrEqual(e => e.DecimalAge, 25.0));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldGreaterThanOrEqual_WithIntAge_ReturnsMatchingAndOlder()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 17),
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThanOrEqual(e => e.Age, 18));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age >= 18));
    }

    [Fact]
    public async Task FieldGreaterThan_WithDateTime_ReturnsNewerDocuments()
    {
        // Arrange
        var cutoff = DateTime.UtcNow.SubtractDays(5);
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 20, createdUtc: DateTime.UtcNow.SubtractDays(10)),
            EmployeeGenerator.Generate(age: 25, createdUtc: DateTime.UtcNow.SubtractDays(1))
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThan(e => e.CreatedUtc, cutoff));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldGreaterThan_WithIntAge_ReturnsOlderEmployees()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 19),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldGreaterThan(e => e.Age, 18));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age > 18));
    }

    [Fact]
    public async Task FieldGreaterThan_WithLongValue_UsesLongRangeQuery()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldGreaterThan(e => e.Age, (long)25));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.True(result.Documents.All(d => d.Age > 25));
    }

    [Fact]
    public async Task FieldGreaterThan_WithStringOnAnalyzedFieldWithKeyword_ResolvesToKeyword()
    {
        // Arrange — Name is text with .keyword sub-field; string range should auto-resolve to keyword
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Alpha"),
            EmployeeGenerator.Generate(name: "Beta"),
            EmployeeGenerator.Generate(name: "Gamma")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(
            q => q.FieldGreaterThan(e => e.Name, "Beta"));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Gamma", result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldGreaterThan_WithStringOnAnalyzedFieldWithNoKeyword_ThrowsQueryValidationException()
    {
        // Arrange
        var employee = EmployeeGenerator.Generate(name: "Eric");
        employee.PhoneNumbers = [new PhoneInfo { Number = "555-1234" }];
        await _employeeRepository.AddAsync(employee, o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q
                .FieldGreaterThan(e => e.PhoneNumbers[0].Number, "500"));
        });

        Assert.Contains("analyzed text field", ex.Message);
        Assert.Contains(".keyword", ex.Message);
    }

    [Fact]
    public async Task FieldGreaterThan_WithStringOnKeywordField_ReturnsMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(companyName: "Alpha"),
            EmployeeGenerator.Generate(companyName: "Beta"),
            EmployeeGenerator.Generate(companyName: "Gamma")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(
            q => q.FieldGreaterThan(e => e.CompanyName, "Beta"));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Gamma", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldHasValueIf_WhenConditionFalse_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldHasValueIf(e => e.Name, false));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldHasValueIf_WhenConditionTrue_FiltersToDocumentsWithValue()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric"),
            EmployeeGenerator.Generate(age: 20)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldHasValueIf(e => e.Name, true));

        // Assert
        Assert.Single(result.Documents);
        Assert.NotNull(result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldLessThanOrEqual_WithDateTimeOffset_ReturnsOlderDocuments()
    {
        // Arrange
        var cutoff = DateTimeOffset.UtcNow.AddDays(5);
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 20, nextReview: DateTimeOffset.UtcNow.AddDays(1)),
            EmployeeGenerator.Generate(age: 25, nextReview: DateTimeOffset.UtcNow.AddDays(10))
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldLessThanOrEqual(e => e.NextReview, cutoff));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldLessThanOrEqual_WithIntAge_ReturnsMatchingAndYounger()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldLessThanOrEqual(e => e.Age, 25));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age <= 25));
    }

    [Fact]
    public async Task FieldLessThanOrEqual_WithLongValue_UsesLongRangeQuery()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldLessThanOrEqual(e => e.Age, (long)25));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age <= 25));
    }

    [Fact]
    public async Task FieldLessThanOrEqual_WithStringOnKeywordField_ReturnsMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(companyName: "Alpha"),
            EmployeeGenerator.Generate(companyName: "Beta"),
            EmployeeGenerator.Generate(companyName: "Gamma")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(
            q => q.FieldLessThanOrEqual(e => e.CompanyName, "Beta"));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => String.Compare(d.CompanyName, "Beta", StringComparison.Ordinal) <= 0));
    }

    [Fact]
    public async Task FieldLessThan_WithIntAge_ReturnsYoungerEmployees()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldLessThan(e => e.Age, 25));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.True(result.Documents.All(d => d.Age < 25));
    }

    [Fact]
    public async Task FieldNotContains_OnKeywordField_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(companyName: "Exceptionless"), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldNotContains(e => e.CompanyName, "Exception"));
        });

        Assert.Contains("non-analyzed", ex.Message);
        Assert.Contains("FieldNotEquals", ex.Message);
    }

    [Fact]
    public async Task FieldNotContains_WithMatchingToken_ExcludesDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(name: "Eric J. Smith"),
            EmployeeGenerator.Generate(name: "Blake Niemyjski")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldNotContains(e => e.Name, "Eric"));

        // Assert
        Assert.Single(result.Documents);
        Assert.Equal("Blake Niemyjski", result.Documents.First().Name);
    }

    [Fact]
    public async Task FieldNotEqualsIf_WhenConditionTrue_ExcludesMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldNotEqualsIf(e => e.CompanyName, "Acme", true));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Globex", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldNotEquals_WithNonNullValue_ExcludesMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Acme"),
            EmployeeGenerator.Generate(age: 25, companyName: "Globex"),
            EmployeeGenerator.Generate(age: 30, companyName: "Acme")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldNotEquals(e => e.CompanyName, "Acme"));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Globex", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldNot_WithMultipleConditions_ExcludesDocumentsMatchingAny()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Active"),
            EmployeeGenerator.Generate(age: 25, companyName: "Inactive"),
            EmployeeGenerator.Generate(age: 30, companyName: "Pending")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldNot(g => g
            .FieldEquals(f => f.CompanyName, "Active")
            .FieldEquals(f => f.CompanyName, "Inactive")
        ));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Pending", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldNot_WithSingleCondition_ExcludesMatchingDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "Active"),
            EmployeeGenerator.Generate(age: 25, companyName: "Inactive"),
            EmployeeGenerator.Generate(age: 30, companyName: "Active")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldNot(g => g
            .FieldEquals(f => f.CompanyName, "Active")
        ));

        // Assert
        Assert.Equal(1, result.Total);
        Assert.Equal("Inactive", result.Documents.First().CompanyName);
    }

    [Fact]
    public async Task FieldOr_WithBuilderApi_SupportsDynamicConditionalGroups()
    {
        // Arrange
        var companyId = "test-company";
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyId: companyId),
            EmployeeGenerator.Generate(age: 25, companyId: "other"),
            EmployeeGenerator.Generate(age: 30, companyId: "another")
        ], o => o.ImmediateConsistency());

        var includeAgeFilter = true;
        var group = FieldConditionGroup<Employee>.Or();
        group.FieldEquals(f => f.CompanyId, companyId);
        if (includeAgeFilter)
            group.FieldEquals(f => f.Age, 25);

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(group));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithEmptyLambda_ReturnsAllDocuments()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => { }));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithFieldEmpty_MatchesDocumentsWithOrWithoutValue()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyName: "TestCo"),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30, companyName: "OtherCo")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => g
            .FieldEquals(f => f.CompanyName, "TestCo")
            .FieldEmpty(f => f.CompanyName)
        ));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithMixedRangeAndEquals_MatchesBothConditions()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25, companyName: "Special"),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => g
            .FieldGreaterThan(f => f.Age, 28)
            .FieldEquals(f => f.CompanyName, "Special")
        ));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithNestedFieldAnd_ProducesCorrectBoolQuery()
    {
        // Arrange
        var companyId = "test-company";
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyId: companyId, companyName: "TestCo"),
            EmployeeGenerator.Generate(age: 25, companyId: companyId, companyName: "OtherCo"),
            EmployeeGenerator.Generate(age: 30, companyId: "other-company")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => g
            .FieldEquals(f => f.Age, 30)
            .FieldAnd(g2 => g2
                .FieldEquals(f => f.CompanyId, companyId)
                .FieldEquals(f => f.CompanyName, "TestCo")
            )
        ));

        // Assert
        Assert.Equal(2, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithNullRangeInsideGroup_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldOr(g => g
                .FieldEquals(f => f.CompanyName, "Acme")
                .FieldCondition(f => f.Age, ComparisonOperator.GreaterThan, (object?)null)
            ));
        });

        Assert.Contains("null value", ex.Message);
        Assert.Contains("GreaterThan", ex.Message);
    }

    [Fact]
    public async Task FieldOr_WithSingleCondition_UnwrapsWithoutBoolQuery()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18),
            EmployeeGenerator.Generate(age: 25)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => g
            .FieldEquals(f => f.Age, 18)
        ));

        // Assert
        Assert.Equal(1, result.Total);
    }

    [Fact]
    public async Task FieldOr_WithTwoConditions_MatchesEitherCondition()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 18, companyId: "company1"),
            EmployeeGenerator.Generate(age: 25, companyId: "company2"),
            EmployeeGenerator.Generate(age: 30, companyId: "company3")
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q.FieldOr(g => g
            .FieldEquals(f => f.Age, 18)
            .FieldEquals(f => f.Age, 25)
        ));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age is 18 or 25));
    }

    [Fact]
    public async Task FieldRange_WithCollectionValue_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldCondition(e => e.Age, ComparisonOperator.GreaterThan, new object[] { 1, 2 }));
        });

        Assert.Contains("collection value", ex.Message);
    }

    [Fact]
    public async Task FieldRange_WithCombinedBounds_ReturnsDocumentsInRange()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 15),
            EmployeeGenerator.Generate(age: 20),
            EmployeeGenerator.Generate(age: 25),
            EmployeeGenerator.Generate(age: 30)
        ], o => o.ImmediateConsistency());

        // Act
        var result = await _employeeRepository.FindAsync(q => q
            .FieldGreaterThanOrEqual(e => e.Age, 20)
            .FieldLessThan(e => e.Age, 30));

        // Assert
        Assert.Equal(2, result.Total);
        Assert.True(result.Documents.All(d => d.Age >= 20 && d.Age < 30));
    }

    [Fact]
    public async Task FieldRange_WithNullValue_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q.FieldGreaterThan(e => e.Age, (object?)null));
        });

        Assert.Contains("null value", ex.Message);
        Assert.Contains("GreaterThan", ex.Message);
    }

    [Fact]
    public async Task FieldRange_WithUnsupportedType_ThrowsQueryValidationException()
    {
        // Arrange
        await _employeeRepository.AddAsync(EmployeeGenerator.Generate(age: 20), o => o.ImmediateConsistency());

        // Act & Assert
        var ex = await Assert.ThrowsAsync<FieldQueryValidationException>(async () =>
        {
            await _employeeRepository.FindAsync(q => q
                .FieldGreaterThan(e => e.Age, new Guid("00000000-0000-0000-0000-000000000001")));
        });

        Assert.Contains("unsupported type", ex.Message);
        Assert.Contains("Guid", ex.Message);
    }

    [Theory]
    [InlineData("companyName:Exceptionless", "companyName")]
    [InlineData("COMPANYNAME:Exceptionless", "COMPANYNAME")]
    [InlineData("name:Eric OR companyName:Exceptionless", "companyName")]
    [InlineData("name:Eric (age:19 OR (companyName:Exceptionless))", "companyName")]
    [InlineData("companyName:(Exceptionless OR Other)", "companyName")]
    [InlineData("NOT companyName:Exceptionless", "companyName")]
    [InlineData("-companyName:Exceptionless", "companyName")]
    [InlineData("name:Eric NOT (companyName:Exceptionless)", "companyName")]
    [InlineData("companyName:Except*", "companyName")]
    [InlineData("companyName:/Except.*/", "companyName")]
    [InlineData("companyName:[A TO Z]", "companyName")]
    [InlineData("companyName:>A", "companyName")]
    [InlineData("_exists_:companyName", "companyName")]
    [InlineData("_missing_:companyName", "companyName")]
    [InlineData("company\\-name:Exceptionless", "company-name")]
    [InlineData("aliasedage:19", "aliasedage")]
    [InlineData("name.keyword:Eric", "name.keyword")]
    [InlineData("_all:Exceptionless", "_all")]
    [InlineData("*:Exceptionless", "*")]
    [InlineData("comp*:Exceptionless", "comp*")]
    [InlineData("_exists_:*", "*")]
    [InlineData("*:*", "*")]
    [InlineData("*", "id")]
    [InlineData("@timestamp:>2020-01-01", "@timestamp")]
    [InlineData("@include:myquery", "aliasedage")]
    [InlineData("Exceptionless", "id")]
    [InlineData("name:((Exceptionless))", "id")]
    public async Task FindAsync_WithFieldMissingFromAllowedQueryFields_ThrowsQueryValidationException(string expression, string rejectedField)
    {
        // Arrange
        _configuration.Employees.AllowedQueryFields.Add("name");
        _configuration.Employees.AllowedQueryFields.Add("age");

        // Act
        var filterException = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.FilterExpression(expression)));
        var searchException = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.SearchExpression(expression)));

        // Assert
        Assert.Contains($"Field '{rejectedField}' is not allowed in query expressions.", filterException.Message);
        Assert.Contains($"Field '{rejectedField}' is not allowed in query expressions.", searchException.Message);
    }

    [Fact]
    public async Task FindAsync_WithAllowedQueryFields_AcceptsOnlyListedNamesAsWritten()
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 19, name: "Eric", companyName: "Exceptionless"),
            EmployeeGenerator.Generate(age: 20, name: "Blake", companyName: "Exceptionless")
        ], o => o.ImmediateConsistency());
        var allowedFields = _configuration.Employees.AllowedQueryFields;
        allowedFields.Add("name");
        allowedFields.Add("aliasedage");

        // Act & Assert
        Assert.Equal(1, (await _employeeRepository.FindAsync(q => q.FilterExpression("NAME:eric aliasedage:(19 OR 21)"))).Total);
        Assert.Equal(1, (await _employeeRepository.FindAsync(q => q.FilterExpression("@include:myquery OR name:eric"))).Total);
        Assert.Equal(2, (await _employeeRepository.FindAsync(q => q.SearchExpression("name:(eric blake)"))).Total);

        // The escaped operator and field name stay part of the term.
        Assert.Equal(0, (await _employeeRepository.FindAsync(q => q.SearchExpression("name:zzz*\\ OR\\ companyName\\:Exceptionless"))).Total);

        // A term without a field needs every default field.
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.SearchExpression("eric")));
        Assert.Contains("'id'", ex.Message);
        Assert.Contains("'peerReviews.reviewerEmployeeId'", ex.Message);
        allowedFields.Add("id");
        allowedFields.Add("peerReviews.reviewerEmployeeId");
        Assert.Equal(1, (await _employeeRepository.FindAsync(q => q.SearchExpression("eric"))).Total);

        // The same check answers validation requests and protects writes by query.
        var validation = await _configuration.Employees.QueryParser.ValidateQueryAsync("companyName:Exceptionless");
        Assert.False(validation.IsValid);
        await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.RemoveAllAsync(q => q.FilterExpression("companyName:Exceptionless"), o => o.ImmediateConsistency()));
        Assert.Equal(2, await _employeeRepository.CountAsync());
    }

    [Fact]
    public async Task FindAsync_WithAllowedFields_DoesNotRestrictTypedQueriesOrSystemFilters()
    {
        // Arrange
        var deleted = EmployeeGenerator.Generate(age: 21, name: "Deleted", companyName: "Exceptionless");
        deleted.IsDeleted = true;
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 19, name: "Eric", companyName: "Exceptionless"),
            EmployeeGenerator.Generate(age: 20, name: "Blake", companyName: "Other"),
            deleted
        ], o => o.ImmediateConsistency());
        _configuration.Employees.AllowedQueryFields.Add("name");
        _configuration.Employees.AllowedSortFields.Add("age");
        _configuration.Employees.AllowedAggregationFields.Add("age");
        var systemFilter = new RepositoryQuery<Employee>().FilterExpression("companyName:Exceptionless");

        // Act & Assert
        var results = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.CompanyName, "Exceptionless").SortDescending(e => e.CompanyName));
        Assert.Equal("Eric", Assert.Single(results.Documents).Name);

        results = await _employeeRepository.FindAsync(q => q.SearchExpression("name:(eric blake deleted)").SystemFilter(systemFilter).SortExpression("-age"));
        Assert.Equal("Eric", Assert.Single(results.Documents).Name);

        var systemExpressions = new RepositoryQuery<Employee>().SearchExpression("companyName:Exceptionless").SortExpression("companyName").AggregationsExpression("terms:companyName");
        results = await _employeeRepository.FindAsync(q => q.FilterExpression("name:eric").SystemFilter(systemExpressions));
        Assert.Equal("Eric", Assert.Single(results.Documents).Name);
        Assert.Single(results.Aggregations);

        // A system filter does not open up the other expressions of the same query.
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.SearchExpression("companyName:Exceptionless").SystemFilter(systemFilter)));
        Assert.Contains("'companyName'", ex.Message);
        await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.SortExpression("companyName").SystemFilter(systemFilter)));
        await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.CountAsync(q => q.AggregationsExpression("terms:companyName").SystemFilter(systemFilter)));
    }

    [Theory]
    [InlineData("filter", "name:(eric OR blake)", "companyName:Exceptionless", "yearsEmployed:>=0", "query")]
    [InlineData("search", "name:(eric blake)", "companyName:Exceptionless", "yearsEmployed:>=0", "query")]
    [InlineData("sort", "-age", "companyName", "yearsEmployed", "sort")]
    [InlineData("aggregation", "max:age", "terms:companyName", "max:yearsEmployed", "aggregation")]
    public async Task FindAsync_WithSystemFilterThatSetsTheSameExpression_ChecksOnlyTheExpressionOfTheQuery(string kind, string allowed, string system, string rejected, string queryType)
    {
        // Arrange
        await _employeeRepository.AddAsync([
            EmployeeGenerator.Generate(age: 19, name: "Eric", companyName: "Exceptionless"),
            EmployeeGenerator.Generate(age: 20, name: "Blake", companyName: "Other"),
            EmployeeGenerator.Generate(age: 21, name: "Joe", companyName: "Exceptionless")
        ], o => o.ImmediateConsistency());
        _configuration.Employees.AllowedQueryFields.Add("name");
        _configuration.Employees.AllowedSortFields.Add("age");
        _configuration.Employees.AllowedAggregationFields.Add("age");
        var systemFilter = AddExpression(new RepositoryQuery<Employee>(), kind, system);

        // Act
        var results = await _employeeRepository.FindAsync(q => AddExpression(q, kind, allowed).SystemFilter((ISystemFilter)systemFilter));
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => AddExpression(q, kind, rejected).SystemFilter((ISystemFilter)systemFilter)));

        // Assert
        Assert.Equal($"Invalid query: Field 'yearsEmployed' is not allowed in {queryType} expressions.", ex.Message);
        if (kind is "filter" or "search")
            Assert.Equal("Eric", Assert.Single(results.Documents).Name);
        else
            Assert.Equal(3, results.Total);
        if (kind is "sort")
            Assert.Equal("Blake", results.Documents.Last().Name);
        if (kind is "aggregation")
            Assert.Equal("terms_companyName", Assert.Single(results.Aggregations).Key);
    }

    [Theory]
    [InlineData("filter")]
    [InlineData("search")]
    public async Task FindAsync_WithSystemFilterThatCreatesItsExpression_AcceptsEveryPage(string kind)
    {
        // Arrange
        await _employeeRepository.AddAsync(Enumerable.Range(0, 3).Select(_ => EmployeeGenerator.Generate(name: "Eric", companyName: "Exceptionless")), o => o.ImmediateConsistency());
        _configuration.Employees.AllowedQueryFields.Add("name");
        var systemFilter = new ExpressionSystemFilter("companyName:Exceptionless");

        // Act
        var results = await _employeeRepository.FindAsync(q => AddExpression(q, kind, "name:eric").SystemFilter(systemFilter), o => o.PageLimit(1));
        int count = results.Documents.Count;
        while (await results.NextPageAsync())
            count += results.Documents.Count;

        // Assert
        Assert.Equal(3, count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsync_WithBeforeQueryHandlerThatAddsAnExpression_ChecksTheExpression(bool useSystemFilter)
    {
        // Arrange
        _configuration.Employees.AllowedQueryFields.Add("name");
        var systemFilter = new RepositoryQuery<Employee>().FilterExpression("companyName:Exceptionless");
        using var handler = _employeeRepository.BeforeQuery.AddHandler((_, args) =>
        {
            args.Query.SearchExpression("age:19");
            return Task.CompletedTask;
        });

        // Act
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => useSystemFilter ? q.SystemFilter(systemFilter) : q));

        // Assert
        Assert.Equal("Invalid query: Field 'age' is not allowed in query expressions.", ex.Message);
    }

    [Fact]
    public async Task RemoveAllAsync_WithoutCacheAndWithFieldMissingFromAllowedQueryFields_ThrowsAndRemovesNothing()
    {
        // Arrange
        var repository = new IdentityWithNoCachingRepository(_configuration);
        await repository.AddAsync(IdentityGenerator.GenerateIdentities(3), o => o.ImmediateConsistency());
        _configuration.Identities.AllowedQueryFields.Add("name");

        // Act
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => repository.RemoveAllAsync(q => q.FilterExpression("_exists_:id"), o => o.ImmediateConsistency()));

        // Assert
        Assert.Equal("Invalid query: Field 'id' is not allowed in query expressions.", ex.Message);
        Assert.Equal(3, await repository.CountAsync());
    }

    [Theory]
    [InlineData("companyName", "companyName")]
    [InlineData("-companyName", "companyName")]
    [InlineData("age -COMPANYNAME", "COMPANYNAME")]
    [InlineData("-(age companyName)", "companyName")]
    [InlineData("aliasedage", "aliasedage")]
    [InlineData("name", "name")]
    [InlineData("@timestamp", "@timestamp")]
    [InlineData("id", "id")]
    public async Task FindAsync_WithFieldMissingFromAllowedSortFields_ThrowsQueryValidationException(string sort, string rejectedField)
    {
        // Arrange
        _configuration.Employees.AllowedQueryFields.Add("name");
        _configuration.Employees.AllowedSortFields.Add("age");

        // Act
        var ex = await Assert.ThrowsAsync<ParserQueryValidationException>(() => _employeeRepository.FindAsync(q => q.FilterExpression("name:eric").SortExpression(sort)));

        // Assert
        Assert.Contains($"Field '{rejectedField}' is not allowed in sort expressions.", ex.Message);
        await _employeeRepository.FindAsync(q => q.FilterExpression("name:eric").SortExpression("-AGE"));
    }

    public static TheoryData<string> SystemFilterConditions => ["expression", "search", "field", "id", "excludedId", "date", "elastic"];

    [Theory]
    [MemberData(nameof(SystemFilterConditions))]
    public async Task FindAsync_WithSystemFilterOfTheSameKind_AppliesBothFilters(string condition)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();
        RepositoryQueryDescriptor<Employee> query = q => AddCondition(q, condition, [both, onlyFilter], onlySystemFilter)
            .SystemFilter((ISystemFilter)AddCondition(new RepositoryQuery<Employee>(), condition, [both, onlySystemFilter], onlyFilter));

        // Act
        var results = await _employeeRepository.FindAsync(query);
        long count = await _employeeRepository.CountAsync(query);
        bool exists = await _employeeRepository.ExistsAsync(query);

        // Assert
        Assert.Equal(both.Id, Assert.Single(results.Documents).Id);
        Assert.Equal(1, results.Total);
        Assert.Equal(1, count);
        Assert.True(exists);
    }

    [Theory]
    [MemberData(nameof(SystemFilterConditions))]
    public async Task RemoveAllAsync_WithSystemFilterOfTheSameKind_RemovesOnlyDocumentsThatMatchBoth(string condition)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();

        // Act
        long removed = await _employeeRepository.RemoveAllAsync(q => AddCondition(q, condition, [both, onlyFilter], onlySystemFilter)
            .SystemFilter((ISystemFilter)AddCondition(new RepositoryQuery<Employee>(), condition, [both, onlySystemFilter], onlyFilter)), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, removed);
        var remaining = await _employeeRepository.GetAllAsync();
        Assert.Equal(new[] { onlyFilter.Id, onlySystemFilter.Id }.Order(), remaining.Documents.Select(e => e.Id).Order());
    }

    [Fact]
    public async Task PatchAllAsync_WithSystemFilterOfTheSameKind_PatchesOnlyDocumentsThatMatchBoth()
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();

        // Act
        long patched = await _employeeRepository.PatchAllAsync(q => AddCondition(q, "field", [both, onlyFilter], onlySystemFilter)
            .SystemFilter((ISystemFilter)AddCondition(new RepositoryQuery<Employee>(), "field", [both, onlySystemFilter], onlyFilter)), new PartialPatch(new { name = "patched" }), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, patched);
        var results = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.Name, "patched"));
        Assert.Equal(both.Id, Assert.Single(results.Documents).Id);
    }

    [Fact]
    public async Task FindAsync_WithSystemFilterThatCreatesItsQuery_AppliesBothFiltersToEveryPage()
    {
        // Arrange
        await _employeeRepository.AddAsync(Enumerable.Range(0, 6).Select(i => EmployeeGenerator.Generate(age: i < 4 ? 19 : 20, companyId: i is 0 or 1 or 2 or 4 ? EmployeeGenerator.DefaultCompanyId : "1")), o => o.ImmediateConsistency());
        var systemFilter = new CompanySystemFilter(EmployeeGenerator.DefaultCompanyId);

        // Act
        var results = await _employeeRepository.FindAsync(q => q.FieldEquals(e => e.Age, 19).SystemFilter(systemFilter), o => o.PageLimit(1));
        var employees = results.Documents.ToList();
        while (await results.NextPageAsync())
            employees.AddRange(results.Documents);

        // Assert
        Assert.Equal(3, employees.Select(e => e.Id).Distinct().Count());
        Assert.All(employees, e => Assert.Equal((19, EmployeeGenerator.DefaultCompanyId), (e.Age, e.CompanyId)));
    }

    [Fact]
    public async Task FindAsync_WithSystemFilterThatHasRuntimeFields_KeepsRuntimeFieldsOfTheQuery()
    {
        // Arrange
        var (both, _, _) = await AddSystemFilterEmployeesAsync();
        var systemFilter = new RepositoryQuery<Employee>()
            .RuntimeField(new ElasticRuntimeField { Name = "system_age", FieldType = ElasticRuntimeFieldType.Long, Script = "emit(doc['age'].value)" })
            .FilterExpression("system_age:19");

        // Act
        var results = await _employeeRepository.FindAsync(q => q
            .RuntimeField(new ElasticRuntimeField { Name = "filter_age", FieldType = ElasticRuntimeFieldType.Long, Script = "emit(doc['age'].value)" })
            .FilterExpression("filter_age:19").SystemFilter((ISystemFilter)systemFilter));

        // Assert
        Assert.Contains(results.Documents, e => e.Id == both.Id);
        Assert.All(results.Documents, e => Assert.Equal(19, e.Age));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAllAsyncAndRemoveAllAsync_WithoutCache_OnlyChangeDocumentsThatASearchFinds(bool useHandler)
    {
        // Arrange
        var repository = new IdentityWithNoCachingRepository(_configuration);
        var identities = IdentityGenerator.GenerateIdentities(3);
        await repository.AddAsync(identities, o => o.ImmediateConsistency());
        if (useHandler)
        {
            repository.BeforeQuery.AddHandler((_, args) =>
            {
                args.Query.Id(identities[0].Id);
                return Task.CompletedTask;
            });
        }

        RepositoryQueryDescriptor<Identity> query = q => useHandler ? q : q.SystemFilter((ISystemFilter)new RepositoryQuery<Identity>().Id(identities[0].Id));

        // Act
        long patched = await repository.PatchAllAsync(query, new ScriptPatch("ctx._source.name = 'patched';"), o => o.ImmediateConsistency());
        long removed = await repository.RemoveAllAsync(query, o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(1, patched);
        Assert.Equal(1, removed);
        var remaining = await new IdentityWithNoCachingRepository(_configuration).GetAllAsync();
        Assert.Equal(identities.Skip(1).Select(i => i.Id).Order(), remaining.Documents.Select(i => i.Id).Order());
    }

    [Fact]
    public async Task FindAsync_WithSystemFilterAndReusedQuery_AppliesTheNewCondition()
    {
        // Arrange
        var (both, onlyFilter, _) = await AddSystemFilterEmployeesAsync();
        var query = new RepositoryQuery<Employee>().FilterExpression("age:19").SystemFilter((ISystemFilter)new RepositoryQuery<Employee>().FilterExpression("age:(19 OR 20)"));

        // Act
        var first = await _employeeRepository.FindAsync(query);
        query.FilterExpression("age:20");
        var second = await _employeeRepository.FindAsync(query);
        long count = await _employeeRepository.CountAsync(query.FilterExpression("age:21"));

        // Assert
        Assert.Equal(both.Id, Assert.Single(first.Documents).Id);
        Assert.Equal(onlyFilter.Id, Assert.Single(second.Documents).Id);
        Assert.Equal(0, count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FindAsync_WithBeforeQueryHandlerThatReplacesTheExpression_KeepsTheCallersOnlyWhenTheSystemFilterHasOne(bool systemFilterHasExpression)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();
        var systemFilter = new RepositoryQuery<Employee>();
        if (systemFilterHasExpression)
            systemFilter.FilterExpression("age:(19 OR 21)");
        using var handler = _employeeRepository.BeforeQuery.AddHandler((_, args) =>
        {
            args.Query.FilterExpression("age:>=19");
            return Task.CompletedTask;
        });

        // Act
        var results = await _employeeRepository.FindAsync(q => q.FilterExpression("age:(19 OR 20)").SystemFilter((ISystemFilter)systemFilter));

        // Assert
        string[] expected = systemFilterHasExpression ? [both.Id, onlyFilter.Id] : [both.Id, onlyFilter.Id, onlySystemFilter.Id];
        Assert.Equal(expected.Order(), results.Documents.Select(e => e.Id).Order());
    }

    [Theory]
    [InlineData("expression")]
    [InlineData("search")]
    [InlineData("id")]
    public async Task FindAsync_WithBeforeQueryHandlerAndUnrelatedOverlap_UsesTheHandlersCondition(string condition)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();
        var systemFilter = new RepositoryQuery<Employee>().FieldEquals(e => e.CompanyId, [both.CompanyId, onlyFilter.CompanyId, onlySystemFilter.CompanyId]).SortDescending(e => e.Age);
        using var handler = _employeeRepository.BeforeQuery.AddHandler((_, args) =>
        {
            AddCondition(args.Query.As<Employee>(), condition, [both, onlySystemFilter], onlyFilter);
            return Task.CompletedTask;
        });

        // Act: both queries set field conditions and a sort, but only the caller sets the condition that the handler changes
        var results = await _employeeRepository.FindAsync(q => AddCondition(q, condition, [both, both], onlySystemFilter)
            .FieldEquals(e => e.EmploymentType, EmploymentType.FullTime)
            .SortAscending(e => e.Age)
            .SystemFilter((ISystemFilter)systemFilter), o => o.PageLimit(1));
        var ids = results.Documents.Select(e => e.Id).ToList();
        while (await results.NextPageAsync())
            ids.AddRange(results.Documents.Select(e => e.Id));

        // Assert
        Assert.Equal([onlySystemFilter.Id, both.Id], ids);
    }

    [Theory]
    [InlineData("field")]
    [InlineData("excludedId")]
    public async Task FindAsync_WithSharedSystemFilterAndBeforeQueryHandler_DoesNotKeepTheConditionOfAnotherCall(string condition)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();
        var sharedFilter = (ISystemFilter)AddCondition(new RepositoryQuery<Employee>(), condition, [both, onlyFilter], onlySystemFilter);
        var (current, other) = (both, onlyFilter);
        using var handler = _employeeRepository.BeforeQuery.AddHandler((_, args) =>
        {
            AddCondition(args.Query.As<Employee>(), condition, [current, current], other);
            return Task.CompletedTask;
        });

        // Act
        var first = await _employeeRepository.FindAsync(q => q.SystemFilter(sharedFilter));
        (current, other) = (other, current);
        var second = await _employeeRepository.FindAsync(q => q.SystemFilter(sharedFilter));

        // Assert
        Assert.Equal(both.Id, Assert.Single(first.Documents).Id);
        Assert.Equal(onlyFilter.Id, Assert.Single(second.Documents).Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FindAsyncAndRemoveAllAsync_WithOwnQueryClass_KeepsItsConditions(bool useSystemFilter)
    {
        // Arrange
        var (both, onlyFilter, onlySystemFilter) = await AddSystemFilterEmployeesAsync();
        var repository = new AgeQueryEmployeeRepository(_configuration);
        IRepositoryQuery query = new AgeQuery { Age = both.Age };
        if (useSystemFilter)
            query.SystemFilter((ISystemFilter)new RepositoryQuery<Employee>().ExcludedId(onlySystemFilter.Id));

        Type? queryType = null;
        repository.BeforeQuery.AddSyncHandler((_, args) => queryType = args.Query.GetType());

        // Act
        var results = await repository.FindAsync(query);
        long removed = await repository.RemoveAllAsync(query, new CommandOptions<Employee>().ImmediateConsistency());

        // Assert
        Assert.Equal(both.Id, Assert.Single(results.Documents).Id);
        Assert.Equal(1, removed);
        var remaining = await _employeeRepository.GetAllAsync();
        Assert.Equal(new[] { onlyFilter.Id, onlySystemFilter.Id }.Order(), remaining.Documents.Select(e => e.Id).Order());
        Assert.Equal(typeof(AgeQuery), queryType);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PatchAllAsyncAndRemoveAllAsync_WithSystemFilterAndCache_InvalidateCacheWithSystemFilterConditions(bool remove)
    {
        // Arrange
        var (both, _, _) = await AddSystemFilterEmployeesAsync();
        var repository = new QueryInvalidationEmployeeRepository(_configuration);
        var query = new RepositoryQuery<Employee>().Id(both.Id).SystemFilter(new CompanySystemFilter(both.CompanyId));
        var options = new CommandOptions<Employee>().ImmediateConsistency();

        // Act
        long changed = remove
            ? await repository.RemoveAllAsync(query, options.Cache(false))
            : await repository.PatchAllAsync(query, new ScriptPatch("ctx._source.name = 'patched';"), options);

        // Assert
        Assert.Equal(1, changed);
        Assert.Equal(both.CompanyId, Assert.Single(repository.InvalidatedConditions).Value);
    }

    private async Task<(Employee Both, Employee OnlyFilter, Employee OnlySystemFilter)> AddSystemFilterEmployeesAsync()
    {
        var utcNow = DateTime.UtcNow;
        var onlyFilter = EmployeeGenerator.Generate(age: 20, name: "filter", createdUtc: utcNow.AddDays(-30));
        var both = EmployeeGenerator.Generate(age: 19, name: "both", createdUtc: utcNow.AddDays(-20));
        var onlySystemFilter = EmployeeGenerator.Generate(age: 21, name: "system", createdUtc: utcNow.AddDays(-10));
        await _employeeRepository.AddAsync([both, onlyFilter, onlySystemFilter], o => o.ImmediateConsistency());
        return (both, onlyFilter, onlySystemFilter);
    }

    private static IRepositoryQuery<Employee> AddCondition(IRepositoryQuery<Employee> query, string condition, Employee[] matches, Employee excluded)
    {
        return condition switch
        {
            "expression" => query.FilterExpression($"age:({matches[0].Age} OR {matches[1].Age})"),
            "search" => query.SearchExpression($"age:({matches[0].Age} OR {matches[1].Age})"),
            "field" => query.FieldEquals(e => e.Age, matches.Select(e => e.Age)),
            "id" => query.Id(matches.Select(e => e.Id)),
            "excludedId" => query.ExcludedId(excluded.Id),
            "date" => query.DateRange(matches.Min(e => e.CreatedUtc).AddDays(-1), matches.Max(e => e.CreatedUtc).AddDays(1), (Employee e) => e.CreatedUtc),
            "elastic" => query.ElasticFilter(new TermsQuery { Field = "age", Terms = new TermsQueryField(matches.Select(e => (FieldValue)e.Age).ToArray()) }),
            _ => throw new ArgumentOutOfRangeException(nameof(condition), condition, null)
        };
    }

    private static IRepositoryQuery<Employee> AddExpression(IRepositoryQuery<Employee> query, string kind, string expression)
    {
        return kind switch
        {
            "filter" => query.FilterExpression(expression),
            "search" => query.SearchExpression(expression),
            "sort" => query.SortExpression(expression),
            "aggregation" => query.AggregationsExpression(expression),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null)
        };
    }

    private sealed class AgeQuery : RepositoryQuery<Employee>
    {
        public int Age { get; init; }
    }

    private sealed class AgeQueryEmployeeRepository : ElasticRepositoryBase<Employee>
    {
        public AgeQueryEmployeeRepository(MyAppElasticConfiguration configuration) : base(configuration.Employees)
        {
            DisableCache();
        }

        protected override IRepositoryQuery ConfigureQuery(IRepositoryQuery<Employee> query)
        {
            base.ConfigureQuery(query);
            return query is AgeQuery ageQuery ? query.FieldEquals(e => e.Age, ageQuery.Age) : query;
        }
    }

    private sealed class QueryInvalidationEmployeeRepository(MyAppElasticConfiguration configuration) : ElasticRepositoryBase<Employee>(configuration.Employees)
    {
        public ICollection<FieldCondition> InvalidatedConditions { get; private set; } = [];

        protected override Task InvalidateCacheByQueryAsync(IRepositoryQuery<Employee> query)
        {
            InvalidatedConditions = query.GetFieldConditions();
            return base.InvalidateCacheByQueryAsync(query);
        }
    }

    private sealed class CompanySystemFilter(string companyId) : ISystemFilter
    {
        public IRepositoryQuery GetQuery()
        {
            return new RepositoryQuery<Employee>().FieldEquals(e => e.CompanyId, companyId);
        }
    }

    private sealed class ExpressionSystemFilter(string expression) : ISystemFilter
    {
        private int _count;

        public IRepositoryQuery GetQuery()
        {
            return new RepositoryQuery<Employee>().FilterExpression($"{expression} OR companyName:unused{_count++}");
        }
    }
}
