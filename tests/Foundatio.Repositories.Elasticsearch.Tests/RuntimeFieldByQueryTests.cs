using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class RuntimeFieldByQueryTests : ElasticRepositoryTestBase
{
    private readonly UncachedRepository<Employee> _repository;

    public RuntimeFieldByQueryTests(ITestOutputHelper output) : base(output)
    {
        _repository = new UncachedRepository<Employee>(_configuration.Employees);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Theory]
    [InlineData("query")]
    [InlineData("resolver")]
    [InlineData("systemFilter")]
    [InlineData("handler")]
    public async Task RemoveAllAsync_WithRuntimeField_RemovesOnlyDocumentsThatASearchFinds(string source)
    {
        // Arrange
        await AddEmployeesAsync();
        var (query, options) = GetQueryAndOptions(source);
        Assert.Equal(3, await _repository.CountAsync(query(), options()));

        // Act
        long removed = await _repository.RemoveAllAsync(query(), options());

        // Assert
        Assert.Equal(3, removed);
        var remaining = await _repository.GetAllAsync();
        Assert.Equal(20, Assert.Single(remaining.Documents).Age);
    }

    [Fact]
    public async Task RemoveAllAsync_WithRuntimeFieldAndNoMatch_RemovesNothing()
    {
        // Arrange
        await AddEmployeesAsync();

        // Act
        long removed = await _repository.RemoveAllAsync(q => q.RuntimeField("unmappedAge", ElasticRuntimeFieldType.Long).FilterExpression("NOT unmappedAge:>0"), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(0, removed);
        Assert.Equal(4, await _repository.CountAsync());
    }

    [Theory]
    [InlineData("query")]
    [InlineData("resolver")]
    [InlineData("systemFilter")]
    [InlineData("handler")]
    public async Task PatchAllAsync_WithScriptAndRuntimeField_PatchesOnlyDocumentsThatASearchFinds(string source)
    {
        // Arrange
        await AddEmployeesAsync();
        var (query, options) = GetQueryAndOptions(source);
        Assert.Equal(3, await _repository.CountAsync(query(), options()));

        // Act
        long patched = await _repository.PatchAllAsync(query(), new ScriptPatch("ctx._source.companyName = 'patched';"), options());

        // Assert
        Assert.Equal(3, patched);
        var employees = await _repository.GetAllAsync();
        Assert.Equal(4, employees.Documents.Count);
        Assert.All(employees.Documents, e => Assert.Equal(e.Age is 20 ? "original" : "patched", e.CompanyName));
    }

    [Fact]
    public async Task RemoveAllAsync_WithRuntimeFieldAndSameIdInSeveralIndexes_RemovesOnlyDocumentsThatASearchFinds()
    {
        // Arrange
        var repository = new UncachedRepository<LogEvent>(_configuration.DailyLogEvents);
        var today = DateTime.UtcNow.Date;
        var logEvents = new[] { "first", "second", "third" }.Select((message, day) => LogEventGenerator.Generate(id: "own-id", message: message, createdUtc: today, date: today.AddDays(-day)));
        foreach (var logEvent in logEvents)
            await repository.AddAsync(logEvent, o => o.ImmediateConsistency());
        Assert.Equal(3, await repository.CountAsync());

        // Act
        long removed = await repository.RemoveAllAsync(q => q.RuntimeField("message", ElasticRuntimeFieldType.Keyword).FilterExpression("NOT message:second"), o => o.ImmediateConsistency());

        // Assert
        Assert.Equal(2, removed);
        var remaining = await repository.GetAllAsync();
        Assert.Equal("second", Assert.Single(remaining.Documents).Message);
    }

    [Fact]
    public async Task PatchAllAsync_WithRuntimeFieldAndFailingScript_Throws()
    {
        // Arrange
        await AddEmployeesAsync();
        var (query, options) = GetQueryAndOptions("query");

        // Act & Assert
        await Assert.ThrowsAsync<DocumentException>(() => _repository.PatchAllAsync(query(), new ScriptPatch("throw new Exception('failed');"), options()));
    }

    [Fact]
    public async Task PatchAllAsync_WithScriptRuntimeFieldAndPipeline_ThrowsBeforePatching()
    {
        // Arrange
        await AddEmployeesAsync();
        var repository = new UncachedRepository<Employee>(_configuration.Employees, "_none");
        var (query, options) = GetQueryAndOptions("query");

        // Act
        await Assert.ThrowsAsync<NotSupportedException>(() => repository.PatchAllAsync(query(), new ScriptPatch("ctx._source.companyName = 'patched';"), options()));

        // Assert
        var employees = await _repository.GetAllAsync();
        Assert.All(employees.Documents, e => Assert.Equal("original", e.CompanyName));
    }

    private Task AddEmployeesAsync()
    {
        return _repository.AddAsync(new[] { 10, 20, 30, 40 }.Select(age => EmployeeGenerator.Generate(age: age, companyName: "original")).ToList(), o => o.ImmediateConsistency());
    }

    /// <summary>
    /// The query matches every employee who isn't 20. Without the runtime field the condition matches all of them, because the field isn't mapped.
    /// </summary>
    private (Func<IRepositoryQuery<Employee>> Query, Func<ICommandOptions<Employee>> Options) GetQueryAndOptions(string source)
    {
        var field = new ElasticRuntimeField { Name = "unmappedAge", FieldType = ElasticRuntimeFieldType.Long };

        IRepositoryQuery<Employee> CreateQuery()
        {
            var query = new RepositoryQuery<Employee>().FilterExpression("NOT unmappedAge:20");
            return source switch
            {
                "query" => query.RuntimeField(field),
                "systemFilter" => query.SystemFilter(new RepositoryQuery<Employee>().RuntimeField(field)),
                _ => query
            };
        }

        // One document per page checks that the pages after the first one use the runtime field too.
        ICommandOptions<Employee> CreateOptions()
        {
            var options = new CommandOptions<Employee>().ImmediateConsistency().PageLimit(1);
            return source is "resolver" ? options.RuntimeFieldResolver(name => Task.FromResult(name is "unmappedAge" ? field : null)) : options;
        }

        if (source is "handler")
        {
            _repository.BeforeQuery.AddHandler((_, args) =>
            {
                args.Query.RuntimeField(field);
                return Task.CompletedTask;
            });
        }

        return (CreateQuery, CreateOptions);
    }

    private sealed class UncachedRepository<T> : ElasticRepositoryBase<T> where T : class, IIdentity, new()
    {
        public UncachedRepository(IIndex index, string? pipeline = null) : base(index)
        {
            DisableCache();
            DefaultPipeline = pipeline;
        }
    }
}
