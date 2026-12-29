using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Repositories.Options;
using Microsoft.Extensions.Logging;
using Index = Foundatio.Repositories.Elasticsearch.Configuration.Index;
using QueryValidationException = Foundatio.Repositories.Exceptions.QueryValidationException;

namespace Foundatio.Repositories.Elasticsearch.Queries.Builders;

/// <summary>
/// Reports each field in a text expression that is missing from the matching allow list of the index.
/// </summary>
internal sealed class AllowedFieldsVisitor : ChainableQueryVisitor
{
    internal const string SystemQueryKey = "@SystemQuery";
    private const string IsSystemExpressionKey = "@IsSystemExpression";

    // Expressions can come from users, so don't remember every name that they make up. Concurrent requests can exceed this by a few.
    private const int MaxWarnings = 1000;

    private readonly ConcurrentDictionary<string, bool> _warnings = new(StringComparer.OrdinalIgnoreCase);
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
        ctx.Data[IsSystemExpressionKey] = String.Equals(systemQuery?.SafeGetOption<string>(expressionKey), ctx.Source.SafeGetOption<string>(expressionKey));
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
        {
            var otherFields = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            AddOtherFields(node, allowedFields, otherFields, context);
            if (otherFields.Count > 0)
                Report(otherFields, context);
        }

        return Task.FromResult<IQueryNode?>(node);
    }

    private void Report(ISet<string> fields, IQueryVisitorContext context)
    {
        if (!_index.EnforceAllowedFields)
        {
            foreach (string field in fields)
            {
                string key = $"{context.QueryType}:{field}";
                if (!_warnings.ContainsKey(key) && _warnings.Count < MaxWarnings && _warnings.TryAdd(key, true))
                    _index.Logger.LogWarning("Field {Field} is not in the allowed {QueryType} fields of index {Index}, but an expression uses it. This fails when EnforceAllowedFields is set, which the next major version does by default", field, context.QueryType, _index.Name);
            }

            return;
        }

        string message = $"Index {_index.Name} does not allow these fields in {context.QueryType} expressions: {String.Join(", ", fields)}";

        // Requests to only validate an expression get the error in their result.
        if (context is not IQueryBuilderContext)
            context.AddValidationError(message);
        else
            throw new QueryValidationException(message, fields.First());
    }

    private static void AddOtherFields(IQueryNode node, ISet<string> allowedFields, ISet<string> otherFields, IQueryVisitorContext context)
    {
        if (node is IFieldQueryNode fieldNode)
            otherFields.UnionWith(GetFields(fieldNode, context).Where(f => !allowedFields.Contains(f)));

        foreach (var child in node.Children)
            AddOtherFields(child, allowedFields, otherFields, context);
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
