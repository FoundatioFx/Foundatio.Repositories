using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests.Extensions;

public sealed class ResolverExtensionsTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetResolvedFields_WithBoostedField_KeepsNameAndBoost(bool useAsync)
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        using var resolver = CreateResolver(settings);

        // Act
        List<Field> fields = [new("NAME"), new("NAME", 2)];
        var resolved = useAsync
            ? await resolver.GetResolvedFieldsAsync(fields, TestContext.Current.CancellationToken)
            : resolver.GetResolvedFields(fields);

        // Assert
        Assert.Equal([("name", null), ("NAME", 2d)], resolved.Select(f => (f.Name, f.Boost)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetResolvedFields_WithSortVariants_PreservesSettingsExceptFormat(bool useAsync)
    {
        // Arrange
        using var settings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        using var resolver = CreateResolver(settings);
        var fieldSort = new FieldSort
        {
            Field = "name",
            Format = "yyyy-MM-dd",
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
                Assert.Null(sort.Field.Format);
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

        return ElasticMappingResolver.Create(() => mapping, new Inferrer(settings));
    }
}
