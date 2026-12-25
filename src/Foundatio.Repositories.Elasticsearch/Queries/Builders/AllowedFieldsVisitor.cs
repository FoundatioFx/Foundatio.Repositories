using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Repositories.Options;
using Index = Foundatio.Repositories.Elasticsearch.Configuration.Index;

namespace Foundatio.Repositories.Elasticsearch.Queries.Builders;

/// <summary>
/// Adds a validation error for each field in a text expression that is missing from the matching allow list of the index.
/// </summary>
internal sealed class AllowedFieldsVisitor : ChainableQueryVisitor
{
    internal const string SystemQueryKey = "@SystemQuery";
    private const string IsSystemExpressionKey = "@IsSystemExpression";
    private readonly Index _index;

    public AllowedFieldsVisitor(Index index)
    {
        _index = index;
    }

    /// <summary>
    /// Exempts the next expression parsed with this context if the system filter supplied it.
    /// </summary>
    public static void ExemptSystemExpression(IQueryBuilderContext ctx, string expressionKey)
    {
        var systemQuery = ctx.Source.SafeGetOption<IRepositoryQuery>(SystemQueryKey);
        ctx.Data[IsSystemExpressionKey] = systemQuery?.SafeGetOption<string>(expressionKey) == ctx.Source.SafeGetOption<string>(expressionKey);
    }

    /// <summary>
    /// Marks a child or parent query of the source, so that its expressions are exempt too if the system filter supplied it.
    /// </summary>
    public static IRepositoryQuery MarkSystemQuery(IRepositoryQuery source, IRepositoryQuery relatedQuery)
    {
        var systemQuery = source.SafeGetOption<IRepositoryQuery>(SystemQueryKey);
        if (systemQuery is null || !systemQuery.GetChildQueries().Concat(systemQuery.GetParentQueries()).Contains(relatedQuery))
            return relatedQuery;

        return relatedQuery.Clone().BuildOption(SystemQueryKey, relatedQuery);
    }

    public override Task<IQueryNode?> AcceptAsync(IQueryNode node, IQueryVisitorContext context)
    {
        var allowedFields = context.QueryType switch
        {
            QueryTypes.Aggregation => _index.AllowedAggregationFields,
            QueryTypes.Sort => _index.AllowedSortFields,
            _ => _index.AllowedQueryFields
        };

        bool isSystemExpression = context.Data.Remove(IsSystemExpressionKey, out object? value) && value is true;
        if (allowedFields.Count > 0 && !isSystemExpression)
            ValidateFields(node, allowedFields, context);

        return Task.FromResult<IQueryNode?>(node);
    }

    private static void ValidateFields(IQueryNode node, ISet<string> allowedFields, IQueryVisitorContext context)
    {
        if (node is IFieldQueryNode fieldNode)
        {
            foreach (string field in GetFields(fieldNode, context).Where(f => !allowedFields.Contains(f)))
                context.AddValidationError($"Field '{field}' is not allowed in {context.QueryType} expressions.");
        }

        foreach (var child in node.Children)
            ValidateFields(child, allowedFields, context);
    }

    private static string[] GetFields(IFieldQueryNode node, IQueryVisitorContext context)
    {
        string[] writtenField = String.IsNullOrEmpty(node.Field) ? [] : [node.GetOriginalField().Unescape() ?? node.Field];

        // Aggregation nodes without an operation are parameters such as @exclude. tophits ignores its field and returns whole documents.
        if (context.QueryType is QueryTypes.Aggregation)
            return node.GetOperationType() switch { null => [], AggregationType.TopHits => ["_"], _ => writtenField };

        // The field of a group covers the terms directly inside it.
        if (writtenField.Length > 0 || node is GroupNode || context.QueryType is QueryTypes.Sort || !String.IsNullOrEmpty(node.GetGroupNode()?.Field))
            return writtenField;

        // Elasticsearch searches all fields when no default fields are configured.
        return context.DefaultFields is { Length: > 0 } defaultFields ? defaultFields : ["*"];
    }
}
