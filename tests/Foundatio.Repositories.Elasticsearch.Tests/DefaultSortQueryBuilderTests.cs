using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class DefaultSortQueryBuilderTests : TestWithLoggingBase
{
    public DefaultSortQueryBuilderTests(ITestOutputHelper output) : base(output)
    {
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task BuildAsync_WithTextMappedId_SortsByKeywordSubFieldOnce(bool explicitSort, bool hasKeywordSubField)
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        var idProperty = new TextProperty { Fields = hasKeywordSubField ? new Properties { { "keyword", new KeywordProperty() } } : null };
        using var resolver = CreateResolver(settings, idProperty);
        var query = new RepositoryQuery<Employee>();

        // Act
        var sorts = await BuildSortsAsync(explicitSort ? query.SortDescending(e => e.Id) : query, resolver);

        // Assert
        Assert.Equal("id.keyword", Assert.Single(sorts).Field!.Field.Name);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task BuildAsync_WithNormalizedSortSubField_BreaksTiesByKeywordSubField(bool explicitSort, bool hasKeywordSubField)
    {
        // Arrange
        // The normalizer gives ids that differ only by case the same sort value.
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        var fields = new Properties { { "sort", new KeywordProperty { Normalizer = "sort" } } };
        if (hasKeywordSubField)
            fields.Add("keyword", new KeywordProperty());

        using var resolver = CreateResolver(settings, new TextProperty { Fields = fields });
        var query = new RepositoryQuery<Employee>();

        // Act
        var sorts = await BuildSortsAsync(explicitSort ? query.SortDescending(e => e.Id) : query, resolver);

        // Assert
        string[] expected = explicitSort ? ["id.sort", "id.keyword"] : ["id.keyword"];
        Assert.Equal(expected, sorts.Select(s => s.Field!.Field.Name));
    }

    [Theory]
    [InlineData(false, FieldType.Long)]
    [InlineData(true, null)]
    public async Task BuildAsync_WithNumericId_SortsOnceWithTypeOfId(bool explicitSort, FieldType? expectedUnmappedType)
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        using var resolver = CreateResolver(settings, new LongNumberProperty());
        var query = new RepositoryQuery<Employee>();

        // Act
        var sorts = await BuildSortsAsync(explicitSort ? query.SortDescending(e => e.Id) : query, resolver);

        // Assert
        var sort = Assert.Single(sorts).Field!;
        Assert.Equal("id", sort.Field.Name);
        Assert.Equal(expectedUnmappedType, sort.UnmappedType);
    }

    private static ElasticMappingResolver CreateResolver(ElasticsearchClientSettings settings, IProperty idProperty)
    {
        var mapping = new TypeMapping { Properties = new Properties { { "id", idProperty } } };
        return new ElasticMappingResolver(mapping, new Inferrer(settings), () => null);
    }

    private static async Task<List<SortOptions>> BuildSortsAsync(IRepositoryQuery<Employee> query, ElasticMappingResolver resolver)
    {
        var ctx = new QueryBuilderContext<Employee>(query, new CommandOptions<Employee>());
        ((IElasticQueryVisitorContext)ctx).MappingResolver = resolver;

        await new SortQueryBuilder().BuildAsync(ctx);
        await new DefaultSortQueryBuilder().BuildAsync(ctx);

        return Assert.IsType<List<SortOptions>>(ctx.Data[SortQueryBuilder.SortFieldsKey]);
    }
}
