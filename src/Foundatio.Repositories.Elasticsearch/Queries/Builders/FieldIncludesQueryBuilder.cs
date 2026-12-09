using System;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Search;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Utility;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    /// <summary>
    /// Extension methods for configuring field includes and excludes on <see cref="IRepositoryQuery"/>.
    /// These control Elasticsearch <c>_source</c> filtering to limit which fields are returned.
    /// Includes and excludes from the query are merged with those from <see cref="ICommandOptions"/> at execution time.
    /// Identical resolved include/exclude entries retain include precedence.
    /// </summary>
    public static class FieldIncludesQueryExtensions
    {
        internal const string IncludesKey = "@Includes";

        /// <summary>
        /// Adds a field to the set of included fields returned from Elasticsearch <c>_source</c> filtering.
        /// Multiple calls are additive. These are merged with any includes set via <see cref="IncludeMask{T}"/>
        /// and with includes from <see cref="ICommandOptions"/>.
        /// </summary>
        public static T Include<T>(this T query, Field field) where T : IRepositoryQuery
        {
            return query.AddCollectionOptionValue(IncludesKey, field);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static T Include<T>(this T query, IEnumerable<Field> fields) where T : IRepositoryQuery
        {
            return query.AddCollectionOptionValue(IncludesKey, fields);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static IRepositoryQuery Include<T>(this IRepositoryQuery query, Expression<Func<T, object?>> objectPath)
        {
            return query.AddCollectionOptionValue<IRepositoryQuery, Field>(IncludesKey, objectPath);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static IRepositoryQuery<T> Include<T>(this IRepositoryQuery<T> query, Expression<Func<T, object?>> objectPath) where T : class
        {
            return query.AddCollectionOptionValue<IRepositoryQuery<T>, Field>(IncludesKey, objectPath);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static IRepositoryQuery<T> Include<T>(this IRepositoryQuery<T> query, params Expression<Func<T, object?>>[] objectPaths) where T : class
        {
            if (objectPaths.Length is 0)
                return query;

            foreach (var objectPath in objectPaths)
                query.Include(objectPath);

            return query;
        }

        internal const string IncludesMaskKey = "@IncludesMask";

        /// <summary>
        /// Sets a field mask expression that specifies which fields to include. The expression uses a
        /// Google FieldMask-style syntax where nested fields are grouped with parentheses
        /// (e.g., <c>"id,address(street,city)"</c> expands to <c>id</c>, <c>address.street</c>, <c>address.city</c>).
        /// The parsed fields are merged with any individually added via <see cref="Include{T}(T, Field)"/>.
        /// </summary>
        public static T IncludeMask<T>(this T options, string? maskExpression) where T : IRepositoryQuery
        {
            if (String.IsNullOrEmpty(maskExpression))
            {
                options.Values.Remove(IncludesMaskKey);
                return options;
            }

            return options.BuildOption(IncludesMaskKey, maskExpression);
        }

        internal const string ExcludesKey = "@Excludes";

        /// <summary>
        /// Adds a field to the set of excluded fields omitted from Elasticsearch <c>_source</c> filtering.
        /// Multiple calls are additive. These are merged with any excludes set via <see cref="ExcludeMask{T}"/>
        /// and with excludes from <see cref="ICommandOptions"/>.
        /// Identical resolved include/exclude entries retain include precedence.
        /// </summary>
        /// <remarks>
        /// Setting any explicit excludes on a query will cause default excludes (registered via
        /// <c>AddDefaultExclude</c> on the repository) to be skipped.
        /// </remarks>
        public static T Exclude<T>(this T query, Field field) where T : IRepositoryQuery
        {
            return query.AddCollectionOptionValue(ExcludesKey, field);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static T Exclude<T>(this T query, IEnumerable<Field> fields) where T : IRepositoryQuery
        {
            return query.AddCollectionOptionValue(ExcludesKey, fields);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static IRepositoryQuery<T> Exclude<T>(this IRepositoryQuery<T> query, Expression<Func<T, object?>> objectPath) where T : class
        {
            return query.AddCollectionOptionValue<IRepositoryQuery<T>, Field>(ExcludesKey, objectPath);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static IRepositoryQuery<T> Exclude<T>(this IRepositoryQuery<T> query, params Expression<Func<T, object?>>[] objectPaths) where T : class
        {
            if (objectPaths.Length is 0)
                return query;

            foreach (var objectPath in objectPaths)
                query.Exclude(objectPath);

            return query;
        }

        internal const string ExcludesMaskKey = "@ExcludesMask";

        /// <summary>
        /// Sets a field mask expression that specifies which fields to exclude. The expression uses a
        /// Google FieldMask-style syntax where nested fields are grouped with parentheses
        /// (e.g., <c>"internal(data,logs)"</c> expands to <c>internal.data</c>, <c>internal.logs</c>).
        /// The parsed fields are merged with any individually added via <see cref="Exclude{T}(T, Field)"/>.
        /// </summary>
        public static T ExcludeMask<T>(this T options, string? maskExpression) where T : IRepositoryQuery
        {
            if (maskExpression is null)
            {
                options.Values?.Remove(ExcludesMaskKey);
                return options;
            }

            return options.BuildOption(ExcludesMaskKey, maskExpression);
        }
    }

    /// <summary>
    /// Extension methods for configuring field includes and excludes on <see cref="ICommandOptions"/>.
    /// These control Elasticsearch <c>_source</c> filtering to limit which fields are returned.
    /// Includes and excludes from command options are merged with those from <see cref="IRepositoryQuery"/> at execution time.
    /// Identical resolved include/exclude entries retain include precedence.
    /// </summary>
    /// <remarks>
    /// ID-based caching is skipped when includes or excludes are active to avoid storing incomplete documents in the cache.
    /// </remarks>
    public static class FieldIncludesCommandExtensions
    {
        internal const string IncludesKey = "@Includes";

        /// <summary>
        /// Adds a field to the set of included fields returned from Elasticsearch <c>_source</c> filtering.
        /// Multiple calls are additive. These are merged with any includes set via <see cref="IncludeMask{T}"/>
        /// and with includes from <see cref="IRepositoryQuery"/>.
        /// </summary>
        public static T Include<T>(this T options, Field field) where T : ICommandOptions
        {
            return options.AddCollectionOptionValue(IncludesKey, field);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static T Include<T>(this T options, IEnumerable<Field> fields) where T : ICommandOptions
        {
            return options.AddCollectionOptionValue(IncludesKey, fields);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static ICommandOptions Include<T>(this ICommandOptions options, Expression<Func<T, object?>> objectPath)
        {
            return options.AddCollectionOptionValue<ICommandOptions, Field>(IncludesKey, objectPath);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static ICommandOptions<T> Include<T>(this ICommandOptions<T> options, Expression<Func<T, object?>> objectPath) where T : class
        {
            return options.AddCollectionOptionValue<ICommandOptions<T>, Field>(IncludesKey, objectPath);
        }

        /// <inheritdoc cref="Include{T}(T, Field)"/>
        public static ICommandOptions<T> Include<T>(this ICommandOptions<T> options, params Expression<Func<T, object?>>[] objectPaths) where T : class
        {
            if (objectPaths.Length is 0)
                return options;

            foreach (var objectPath in objectPaths)
                options.Include(objectPath);

            return options;
        }

        internal const string IncludesMaskKey = "@IncludesMask";

        /// <summary>
        /// Sets a field mask expression that specifies which fields to include. The expression uses a
        /// Google FieldMask-style syntax where nested fields are grouped with parentheses
        /// (e.g., <c>"id,address(street,city)"</c> expands to <c>id</c>, <c>address.street</c>, <c>address.city</c>).
        /// The parsed fields are merged with any individually added via <see cref="Include{T}(T, Field)"/>.
        /// </summary>
        public static T IncludeMask<T>(this T options, string? maskExpression) where T : ICommandOptions
        {
            if (maskExpression is null)
            {
                options.Values?.Remove(IncludesMaskKey);
                return options;
            }

            return options.BuildOption(IncludesMaskKey, maskExpression);
        }

        internal const string ExcludesKey = "@Excludes";

        /// <summary>
        /// Adds a field to the set of excluded fields omitted from Elasticsearch <c>_source</c> filtering.
        /// Multiple calls are additive. These are merged with any excludes set via <see cref="ExcludeMask{T}"/>
        /// and with excludes from <see cref="IRepositoryQuery"/>.
        /// Identical resolved include/exclude entries retain include precedence.
        /// </summary>
        public static T Exclude<T>(this T options, Field field) where T : ICommandOptions
        {
            return options.AddCollectionOptionValue(ExcludesKey, field);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static T Exclude<T>(this T options, IEnumerable<Field> fields) where T : ICommandOptions
        {
            return options.AddCollectionOptionValue(ExcludesKey, fields);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static ICommandOptions<T> Exclude<T>(this ICommandOptions<T> options, Expression<Func<T, object?>> objectPath) where T : class
        {
            return options.AddCollectionOptionValue<ICommandOptions<T>, Field>(ExcludesKey, objectPath);
        }

        /// <inheritdoc cref="Exclude{T}(T, Field)"/>
        public static ICommandOptions<T> Exclude<T>(this ICommandOptions<T> options, params Expression<Func<T, object?>>[] objectPaths) where T : class
        {
            if (objectPaths.Length is 0)
                return options;

            foreach (var objectPath in objectPaths)
                options.Exclude(objectPath);

            return options;
        }

        internal const string ExcludesMaskKey = "@ExcludesMask";
        internal const string RequiredFieldsKey = "@RequiredFields";

        /// <summary>
        /// Sets a field mask expression that specifies which fields to exclude. The expression uses a
        /// Google FieldMask-style syntax where nested fields are grouped with parentheses
        /// (e.g., <c>"internal(data,logs)"</c> expands to <c>internal.data</c>, <c>internal.logs</c>).
        /// The parsed fields are merged with any individually added via <see cref="Exclude{T}(T, Field)"/>.
        /// </summary>
        public static T ExcludeMask<T>(this T options, string? maskExpression) where T : ICommandOptions
        {
            if (maskExpression is null)
            {
                options.Values?.Remove(ExcludesMaskKey);
                return options;
            }

            return options.BuildOption(ExcludesMaskKey, maskExpression);
        }

        /// <summary>
        /// Registers fields that must always be included when any <c>_source</c> field restrictions are active.
        /// These are typically set by the repository via <c>ConfigureOptions</c> to carry <c>AddRequiredField</c>
        /// registrations into the query builder pipeline.
        /// </summary>
        internal static T RequiredFields<T>(this T options, IEnumerable<Field> fields) where T : ICommandOptions
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(fields);

            var requiredFields = options.SafeGetOption<List<Field>>(RequiredFieldsKey) ?? [];
            foreach (var field in fields)
            {
                if (!requiredFields.Contains(field))
                    requiredFields.Add(field);
            }

            return options.BuildOption(RequiredFieldsKey, requiredFields);
        }
    }
}

namespace Foundatio.Repositories.Options
{
    public static class ReadFieldIncludesQueryExtensions
    {
        public static ICollection<Field> GetIncludes(this IRepositoryQuery options)
        {
            return options.SafeGetCollection<Field>(FieldIncludesQueryExtensions.IncludesKey);
        }

        public static string? GetIncludeMask(this IRepositoryQuery options)
        {
            return options.SafeGetOption<string>(FieldIncludesQueryExtensions.IncludesMaskKey);
        }

        public static ICollection<Field> GetExcludes(this IRepositoryQuery options)
        {
            return options.SafeGetCollection<Field>(FieldIncludesQueryExtensions.ExcludesKey);
        }

        public static string? GetExcludeMask(this IRepositoryQuery options)
        {
            return options.SafeGetOption<string>(FieldIncludesQueryExtensions.ExcludesMaskKey);
        }
    }

    public static class ReadFieldIncludesCommandExtensions
    {
        public static ICollection<Field> GetIncludes(this ICommandOptions options)
        {
            return options.SafeGetCollection<Field>(FieldIncludesCommandExtensions.IncludesKey);
        }

        public static string? GetIncludeMask(this ICommandOptions options)
        {
            return options.SafeGetOption<string>(FieldIncludesCommandExtensions.IncludesMaskKey);
        }

        public static ICollection<Field> GetExcludes(this ICommandOptions options)
        {
            return options.SafeGetCollection<Field>(FieldIncludesCommandExtensions.ExcludesKey);
        }

        public static string? GetExcludeMask(this ICommandOptions options)
        {
            return options.SafeGetOption<string>(FieldIncludesCommandExtensions.ExcludesMaskKey);
        }

        public static ICollection<Field> GetRequiredFields(this ICommandOptions options)
        {
            return options.SafeGetCollection<Field>(FieldIncludesCommandExtensions.RequiredFieldsKey);
        }
    }
}

namespace Foundatio.Repositories.Elasticsearch.Queries.Builders
{
    /// <summary>
    /// Elasticsearch query builder that applies <c>_source</c> filtering based on field includes and excludes.
    /// </summary>
    /// <remarks>
    /// <para>
    /// At execution time, this builder merges field includes and excludes from all sources into a single set:
    /// </para>
    /// <list type="bullet">
    ///   <item>Individual fields from <see cref="IRepositoryQuery"/> (<c>.Include()</c> / <c>.Exclude()</c>)</item>
    ///   <item>Individual fields from <see cref="ICommandOptions"/> (<c>.Include()</c> / <c>.Exclude()</c>)</item>
    ///   <item>Parsed mask expressions from <see cref="IRepositoryQuery"/> (<c>.IncludeMask()</c> / <c>.ExcludeMask()</c>)</item>
    ///   <item>Parsed mask expressions from <see cref="ICommandOptions"/> (<c>.IncludeMask()</c> / <c>.ExcludeMask()</c>)</item>
    /// </list>
    /// <para>
    /// Identical resolved include/exclude entries retain include precedence (the exclude is dropped).
    /// Required fields are injected when field restrictions are active, and exact required-field exclusions
    /// are removed. A remaining wildcard or parent-path exclusion that would remove a required native field
    /// throws <see cref="ArgumentException"/> before the filtered read request is sent. Use include projections
    /// or narrower explicit exclusions; broader exclusions are not silently dropped. Source-filter matching
    /// is case-sensitive and uses only <c>*</c> as a wildcard.
    /// </para>
    /// </remarks>
    public class FieldIncludesQueryBuilder : IElasticQueryBuilder
    {
        public Task BuildAsync<T>(QueryBuilderContext<T> ctx) where T : class, new()
        {
            if (ctx.Options.SafeGetOption<bool>(ElasticReadOnlyRepositoryBase<T>.FullDocumentSourceKey))
                return Task.CompletedTask;

            var resolver = ctx.GetMappingResolver();

            var includes = new HashSet<Field>();
            includes.AddRange(ctx.Source.GetIncludes());
            includes.AddRange(ctx.Options.GetIncludes());

            string? queryIncludeMask = ctx.Source.GetIncludeMask();
            if (!String.IsNullOrEmpty(queryIncludeMask))
                includes.AddRange(FieldIncludeParser.ParseFieldPaths(queryIncludeMask).Select(f => (Field)f));

            string? optionIncludeMask = ctx.Options.GetIncludeMask();
            if (!String.IsNullOrEmpty(optionIncludeMask))
                includes.AddRange(FieldIncludeParser.ParseFieldPaths(optionIncludeMask).Select(f => (Field)f));

            var excludes = new HashSet<Field>();
            excludes.AddRange(ctx.Source.GetExcludes());
            excludes.AddRange(ctx.Options.GetExcludes());

            string? queryExcludeMask = ctx.Source.GetExcludeMask();
            if (!String.IsNullOrEmpty(queryExcludeMask))
                excludes.AddRange(FieldIncludeParser.ParseFieldPaths(queryExcludeMask).Select(f => (Field)f));

            string? optionExcludeMask = ctx.Options.GetExcludeMask();
            if (!String.IsNullOrEmpty(optionExcludeMask))
                excludes.AddRange(FieldIncludeParser.ParseFieldPaths(optionExcludeMask).Select(f => (Field)f));

            bool hasFieldRestrictions = includes.Count > 0 || excludes.Count > 0;
            var requiredFields = hasFieldRestrictions ? ctx.Options.GetRequiredFields() : (ICollection<Field>)[];
            if (requiredFields.Count > 0 && includes.Count > 0)
                includes.AddRange(requiredFields);

            var resolvedIncludes = resolver.GetResolvedFields(includes).ToArray();
            var resolvedExcludes = resolver.GetResolvedFields(excludes)
                .Where(f => !resolvedIncludes.Contains(f))
                .ToArray();

            if (requiredFields.Count > 0 && resolvedExcludes.Length > 0)
            {
                var resolvedRequiredFields = resolver.GetResolvedFields(requiredFields);
                if (resolvedIncludes.Length is 0)
                    resolvedExcludes = resolvedExcludes.Where(f => !resolvedRequiredFields.Contains(f)).ToArray();

                ValidateRequiredFieldExclusions(resolvedRequiredFields, resolvedExcludes);
            }

            if (resolvedIncludes.Length > 0 || resolvedExcludes.Length > 0)
            {
                var filter = new SourceFilter();
                if (resolvedIncludes.Length > 0)
                    filter.Includes = resolvedIncludes;
                if (resolvedExcludes.Length > 0)
                    filter.Excludes = resolvedExcludes;

                ctx.Search.Source(new SourceConfig(filter));
            }

            return Task.CompletedTask;
        }

        internal static void ValidateRequiredFieldExclusions(ICollection<Field> requiredFields, ICollection<Field> excludes)
        {
            foreach (var excludedField in excludes)
            {
                var pattern = excludedField.Name.AsSpan();
                foreach (var requiredField in requiredFields)
                {
                    var fieldPath = requiredField.Name.AsSpan();
                    while (!fieldPath.IsEmpty)
                    {
                        // Elasticsearch exclusions win over includes, and excluding an object also removes its descendants.
                        if (MatchesSourceField(pattern, fieldPath))
                            throw new ArgumentException($"Source exclusion '{excludedField.Name}' removes required field '{requiredField.Name}'. Use explicit exclusions that preserve required fields or an include projection.", nameof(excludes));

                        int separator = fieldPath.LastIndexOf('.');
                        if (separator < 0)
                            break;

                        fieldPath = fieldPath[..separator];
                    }
                }
            }
        }

        private static bool MatchesSourceField(ReadOnlySpan<char> pattern, ReadOnlySpan<char> field)
        {
            // Source filters use case-sensitive matching with '*' as the only wildcard.
            int patternIndex = 0;
            int fieldIndex = 0;
            int starIndex = -1;
            int starFieldIndex = 0;
            while (fieldIndex < field.Length)
            {
                if (patternIndex < pattern.Length && pattern[patternIndex] is '*')
                {
                    starIndex = patternIndex++;
                    starFieldIndex = fieldIndex;
                }
                else if (patternIndex < pattern.Length && pattern[patternIndex] == field[fieldIndex])
                {
                    patternIndex++;
                    fieldIndex++;
                }
                else if (starIndex >= 0)
                {
                    patternIndex = starIndex + 1;
                    fieldIndex = ++starFieldIndex;
                }
                else
                    return false;
            }

            while (patternIndex < pattern.Length && pattern[patternIndex] is '*')
                patternIndex++;

            return patternIndex == pattern.Length;
        }
    }
}
