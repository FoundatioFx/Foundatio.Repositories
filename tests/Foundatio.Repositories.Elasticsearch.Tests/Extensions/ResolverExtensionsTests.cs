using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests.Extensions;

public sealed class ResolverExtensionsTests
{
    [Fact]
    public async Task GetResolvedFieldsAsync_WithBoostedField_PreservesBoost()
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        using var resolver = CreateResolver(settings);

        // Act
        var resolved = await resolver.GetResolvedFieldsAsync(new List<Field> { new("NAME", 2) }, TestContext.Current.CancellationToken);

        // Assert
        var field = Assert.Single(resolved);
        Assert.Equal("NAME", field.Name);
        Assert.Equal(2, field.Boost);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetResolvedFields_WithSortVariants_PreservesAllSettings(bool useAsync)
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        using var resolver = CreateResolver(settings);
        var fieldSort = new FieldSort
        {
            Field = "name",
            Format = "strict_date_optional_time_nanos",
            Missing = "_last",
            Mode = SortMode.Max,
            Nested = new NestedSortValue { Path = "events" },
            NumericType = FieldSortNumericType.DateNanos,
            Order = SortOrder.Desc,
            UnmappedType = FieldType.Date
        };
        var scoreSort = new SortOptions { Score = new ScoreSort { Order = SortOrder.Desc } };
        var sorts = new List<SortOptions> { fieldSort, scoreSort, null! };

        // Act
        var resolved = useAsync
            ? await resolver.GetResolvedFieldsAsync(sorts, TestContext.Current.CancellationToken)
            : resolver.GetResolvedFields(sorts);

        // Assert
        Assert.Collection(resolved,
            sort =>
            {
                Assert.NotNull(sort.Field);
                Assert.Equal("name.keyword", sort.Field.Field.Name);
                Assert.Equal(fieldSort.Format, sort.Field.Format);
                Assert.Equal(fieldSort.Missing, sort.Field.Missing);
                Assert.Equal(fieldSort.Mode, sort.Field.Mode);
                Assert.Same(fieldSort.Nested, sort.Field.Nested);
                Assert.Equal(fieldSort.NumericType, sort.Field.NumericType);
                Assert.Equal(fieldSort.Order, sort.Field.Order);
                Assert.Equal(fieldSort.UnmappedType, sort.Field.UnmappedType);
            },
            sort => Assert.Same(scoreSort, sort));
        Assert.Equal("name", fieldSort.Field.Name);
    }

    private static ElasticMappingResolver CreateResolver(ElasticsearchClientSettings settings)
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "name", new TextProperty { Fields = new Properties { { "keyword", new KeywordProperty() } } } }
            }
        };

        return ElasticMappingResolver.CreateWithAsyncLoader(_ => Task.FromResult<TypeMapping?>(mapping), new Inferrer(settings));
    }
}
