using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories.Elasticsearch.Queries.Builders;

/// <summary>
/// Adds the id field as the default sort, or as a tiebreaker after the existing sorts.
/// </summary>
public class DefaultSortQueryBuilder : IElasticQueryBuilder
{
    private const string Id = nameof(IIdentity.Id);

    public async Task BuildAsync<T>(QueryBuilderContext<T> ctx) where T : class, new()
    {
        // Get existing sorts from context data (set by SortQueryBuilder or ExpressionQueryBuilder)
        List<SortOptions>? sortFields = null;
        if (ctx.Data.TryGetValue(SortQueryBuilder.SortFieldsKey, out var sortsObj) && sortsObj is List<SortOptions> sorts)
        {
            sortFields = sorts;
        }

        sortFields ??= new List<SortOptions>();
        await EnsureIdSortAsync(ctx, sortFields).AnyContext();
        ctx.Data[SortQueryBuilder.SortFieldsKey] = sortFields;
    }

    /// <summary>
    /// Appends an id sort unless <paramref name="sortFields"/> already contains one, and makes it reject an unmapped id if a cursor needs it.
    /// </summary>
    internal static async Task EnsureIdSortAsync<T>(QueryBuilderContext<T> ctx, List<SortOptions> sortFields) where T : class, new()
    {
        var resolver = ctx.GetMappingResolver();
        string? resolvedId = await resolver.GetResolvedFieldAsync(Id).AnyContext();
        string idField = await resolver.GetNonAnalyzedFieldNameAsync(resolvedId, ElasticMapping.KeywordFieldName).AnyContext() ?? "_id";

        // Elasticsearch rejects a sort on text, but a missing keyword sub-field is handled like an unmapped id below.
        if (await resolver.GetMappingPropertyAsync(idField, followAlias: true).AnyContext() is TextProperty { Fielddata: not true })
            idField += ".keyword";

        // Indexes created outside this library (e.g. by Logstash) may not map id. The code mapping can't reveal that, so
        // let Elasticsearch treat id as missing on those shards instead of failing them. Live and backward cursors skip or
        // repeat documents unless id is a unique tiebreaker, so those searches must still be rejected.
        bool requiresUniqueId = ctx.Options.ShouldUseSearchAfterPaging()
            && (ctx.Options.GetSearchAfterPagingMode() is SearchAfterPagingMode.Live || ctx.Options.HasSearchBefore());

        FieldSort? idSort = null;
        foreach (var sort in sortFields)
        {
            if (sort?.Field is not { Field: { } field } fieldSort)
                continue;

            string? sortFieldName = await resolver.GetSortFieldNameAsync(field).AnyContext();
            if (String.Equals(sortFieldName, idField, StringComparison.Ordinal))
            {
                idSort = fieldSort;
                break;
            }
        }

        if (idSort is null)
            sortFields.Add(new FieldSort { Field = idField, UnmappedType = requiresUniqueId ? null : FieldType.Keyword });
        else if (requiresUniqueId)
            idSort.UnmappedType = null;
    }
}
