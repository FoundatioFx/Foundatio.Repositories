using System;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Options;
using Foundatio.Serializer;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class AllowedFieldsTests : TestWithLoggingBase
{
    private readonly EmployeeExpressionIndex _index;

    public AllowedFieldsTests(ITestOutputHelper output) : base(output)
    {
        _index = new EmployeeExpressionIndex(new ElasticConfiguration(serializer: new SystemTextJsonSerializer(), loggerFactory: Log)) { EnforceAllowedFields = true };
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
    [InlineData("@include:other", "yearsEmployed")]
    [InlineData("Exceptionless", "id")]
    [InlineData("name:((Exceptionless))", "id")]
    [InlineData("peerReviews.reviewerEmployeeId:1", "peerReviews.reviewerEmployeeId")]
    [InlineData("peerReviews:(peerReviews.rating:5 peerReviews.reviewerEmployeeId:1)", "peerReviews.reviewerEmployeeId")]
    public async Task BuildAsync_WithFieldMissingFromAllowedQueryFields_ThrowsQueryValidationException(string expression, string rejectedField)
    {
        // Arrange
        _index.AllowedQueryFields.UnionWith(["name", "age", "peerReviews", "peerReviews.rating"]);

        // Act
        var filterException = await Assert.ThrowsAsync<QueryValidationException>(() => BuildAsync(q => q.FilterExpression(expression)));
        var searchException = await Assert.ThrowsAsync<QueryValidationException>(() => BuildAsync(q => q.SearchExpression(expression)));
        var validation = await _index.QueryParser.ValidateQueryAsync(expression);

        // Assert
        Assert.Equal(rejectedField, filterException.Field);
        Assert.Equal(rejectedField, searchException.Field);
        Assert.False(validation.IsValid);
    }

    [Theory]
    [InlineData("companyName", "companyName")]
    [InlineData("-companyName", "companyName")]
    [InlineData("age -COMPANYNAME", "COMPANYNAME")]
    [InlineData("-(age companyName)", "companyName")]
    [InlineData("aliasedage", "aliasedage")]
    [InlineData("name", "name")]
    [InlineData("@timestamp", "@timestamp")]
    [InlineData("peerReviews.reviewerEmployeeId", "peerReviews.reviewerEmployeeId")]
    public async Task BuildAsync_WithFieldMissingFromAllowedSortFields_ThrowsQueryValidationException(string expression, string rejectedField)
    {
        // Arrange
        _index.AllowedQueryFields.Add("name");
        _index.AllowedSortFields.Add("age");

        // Act
        var ex = await Assert.ThrowsAsync<QueryValidationException>(() => BuildAsync(q => q.FilterExpression("name:eric").SortExpression(expression)));

        // Assert
        Assert.Equal(rejectedField, ex.Field);
    }

    [Theory]
    [InlineData("terms:companyName", "companyName")]
    [InlineData("max:YEARSEMPLOYED", "YEARSEMPLOYED")]
    [InlineData("min:age terms:(companyName)", "companyName")]
    [InlineData("terms:(age max:yearsEmployed)", "yearsEmployed")]
    [InlineData("terms:(age -max:yearsEmployed)", "yearsEmployed")]
    [InlineData("terms:(age terms:(companyName min:age))", "companyName")]
    [InlineData("missing:companyName", "companyName")]
    [InlineData("max:aliasedage", "aliasedage")]
    [InlineData("terms:@timestamp", "@timestamp")]
    [InlineData("terms:*", "*")]
    [InlineData("terms:(age tophits:_)", "_")]
    [InlineData("terms:(age tophits:age)", "_")]
    [InlineData("terms:peerReviews.rating", "peerReviews.rating")]
    public async Task BuildAsync_WithFieldMissingFromAllowedAggregationFields_ThrowsQueryValidationException(string expression, string rejectedField)
    {
        // Arrange
        _index.AllowedQueryFields.Add("name");
        _index.AllowedAggregationFields.Add("age");

        // Act
        var ex = await Assert.ThrowsAsync<QueryValidationException>(() => BuildAsync(q => q.AggregationsExpression(expression)));

        // Assert
        Assert.Equal(rejectedField, ex.Field);
    }

    [Theory]
    [InlineData("query", "NAME:eric aliasedage:(19 OR 21)", "name", "aliasedage")]
    [InlineData("query", "@include:other OR name:eric", "name", "yearsEmployed")]
    [InlineData("query", "name:zzz*\\ OR\\ companyName\\:Exceptionless", "name")]
    [InlineData("query", "eric", "id", "name", "peerReviews.reviewerEmployeeId")]
    [InlineData("query", "*:*", "*")]
    [InlineData("query", "companyName:Exceptionless")]
    [InlineData("sort", "-AGE", "age")]
    [InlineData("aggregation", "terms:(AGE~5 @missing:1 @exclude:19 -max:age)", "age")]
    [InlineData("aggregation", "terms:(age tophits:_)", "age", "_")]
    public async Task BuildAsync_WithAllowedOrEmptyFields_AcceptsExpression(string kind, string expression, params string[] allowedFields)
    {
        // Arrange
        var fields = kind switch { "sort" => _index.AllowedSortFields, "aggregation" => _index.AllowedAggregationFields, _ => _index.AllowedQueryFields };
        fields.UnionWith(allowedFields);

        // Act
        await BuildAsync(q => kind switch
        {
            "sort" => q.SortExpression(expression),
            "aggregation" => q.AggregationsExpression(expression),
            _ => q.SearchExpression(expression)
        });

        // Assert
        Assert.DoesNotContain(Log.LogEntries, e => e.LogLevel is LogLevel.Warning);
    }

    [Fact]
    public async Task BuildAsync_WithoutEnforceAllowedFields_LogsOneWarningPerListAndField()
    {
        // Arrange
        _index.EnforceAllowedFields = false;
        _index.AllowedQueryFields.Add("name");
        _index.AllowedSortFields.Add("name");

        // Act
        for (int i = 0; i < 3; i++)
        {
            await BuildAsync(q => q.FilterExpression("name:eric companyName:Exceptionless"));
            await BuildAsync(q => q.SearchExpression("COMPANYNAME:Exceptionless").SortExpression("companyName"));
        }

        // Assert
        Assert.Equal(2, Log.LogEntries.Count(e => e.LogLevel is LogLevel.Warning));
        Assert.True((await _index.QueryParser.ValidateQueryAsync("companyName:Exceptionless")).IsValid);
    }

    [Fact]
    public async Task BuildAsync_WithoutEnforceAllowedFieldsAndManyFieldNames_StopsLogging()
    {
        // Arrange
        Log.MaxLogEntriesToStore = 2000;
        _index.EnforceAllowedFields = false;
        _index.AllowedQueryFields.Add("name");

        // Act
        for (int i = 0; i < 12; i++)
            await BuildAsync(q => q.FilterExpression(String.Join(" ", Enumerable.Range(i * 100, 100).Select(n => $"field{n}:1"))));

        // Assert
        Assert.Equal(1000, Log.LogEntries.Count(e => e.LogLevel is LogLevel.Warning));
    }

    private Task BuildAsync(Func<IRepositoryQuery<Employee>, IRepositoryQuery<Employee>> configure)
    {
        var options = new CommandOptions<Employee>().ElasticIndex(_index);
        return _index.QueryBuilder.BuildAsync(new QueryBuilderContext<Employee>(configure(new RepositoryQuery<Employee>()), options));
    }

    private sealed class EmployeeExpressionIndex(IElasticConfiguration configuration) : Index<Employee>(configuration, "employees")
    {
        public override void ConfigureIndexMapping(TypeMappingDescriptor<Employee> map)
        {
            map.Properties(p => p
                .Keyword(e => e.Id)
                .Keyword(e => e.CompanyName)
                .Text(e => e.Name, t => t.Fields(f => f.Keyword("keyword")))
                .IntegerNumber(e => e.Age)
                .IntegerNumber(e => e.YearsEmployed)
                .FieldAlias("aliasedage", a => a.Path(e => e.Age))
                .Nested(e => e.PeerReviews, n => n.Properties(r => r.Keyword("reviewerEmployeeId").IntegerNumber("rating"))));
        }

        protected override ElasticMappingResolver CreateMappingResolver()
        {
            return ElasticMappingResolver.Create<Employee>(ConfigureIndexMapping, Configuration.Client.Infer, () => null);
        }

        protected override void ConfigureQueryParser(ElasticQueryParserConfiguration config)
        {
            config.UseIncludes(_ => Task.FromResult<string?>("yearsEmployed:10")).SetDefaultFields(["id", "name", "peerReviews.reviewerEmployeeId"]);
        }
    }
}
