using System;
using System.Collections.Generic;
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
        var mapping = new TypeMapping { Properties = new Properties { { "id", idProperty } } };
        using var resolver = new ElasticMappingResolver(mapping, new Inferrer(settings), () => null);

        var query = new RepositoryQuery<Employee>();
        var ctx = new QueryBuilderContext<Employee>(explicitSort ? query.SortDescending(e => e.Id) : query, new CommandOptions<Employee>());
        ((IElasticQueryVisitorContext)ctx).MappingResolver = resolver;

        // Act
        await new SortQueryBuilder().BuildAsync(ctx);
        await new DefaultSortQueryBuilder().BuildAsync(ctx);

        // Assert
        var sort = Assert.Single(Assert.IsType<List<SortOptions>>(ctx.Data[SortQueryBuilder.SortFieldsKey]));
        Assert.Equal("id.keyword", sort.Field!.Field.Name);
    }
}
