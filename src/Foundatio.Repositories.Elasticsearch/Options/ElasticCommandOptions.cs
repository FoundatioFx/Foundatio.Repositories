using System;
using Elastic.Clients.Elasticsearch;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Options;
using Foundatio.Utility;

namespace Foundatio.Repositories
{
    public static class SetElasticOptionsExtensions
    {
        internal const string SnapshotPagingKey = "@SnapshotPaging";
        internal const string SnapshotPagingScrollIdKey = "@SnapshotPagingScrollId";
        internal const string TrackTotalHitsKey = "@TrackTotalHits";

        public static T TrackTotalHits<T>(this T options, bool enabled = true) where T : ICommandOptions
        {
            return options.BuildOption(TrackTotalHitsKey, enabled);
        }

        internal const string ThrowOnMultiGetErrorsKey = "@ThrowOnMultiGetErrors";

        /// <summary>
        /// Makes <c>GetByIdsAsync</c> throw a <see cref="DocumentException"/> when Elasticsearch could not read a requested
        /// document, for example because its index is closed or its shard is unavailable. By default the error is logged and
        /// the document is omitted, which looks the same as a document that does not exist.
        /// </summary>
        /// <remarks>
        /// Documents that do not exist are still omitted, and so are IDs whose index does not exist. For time-series and
        /// parent/child repositories the error is thrown only when the fallback search does not find the document. The fallback
        /// search must also be complete: an unavailable index, a failed shard or a timeout throws. Documents already in the
        /// cache are returned without a read. Removing documents by ID always behaves as if this option is on.
        /// The exception's <see cref="Exception.Data"/> has every read error under <c>MultiGetErrors</c>, as an
        /// <see cref="System.Collections.Generic.IReadOnlyCollection{T}"/> of <see cref="Elastic.Clients.Elasticsearch.Core.MGet.MultiGetError"/>. It isn't
        /// set when the fallback search itself fails.
        /// </remarks>
        public static T ThrowOnMultiGetErrors<T>(this T options, bool enabled = true) where T : ICommandOptions
        {
            return options.BuildOption(ThrowOnMultiGetErrorsKey, enabled);
        }

        internal const string RequireCompleteResultsKey = "@RequireCompleteResults";

        /// <summary>
        /// Makes a search fail instead of skipping unavailable indexes, failed shards or timed out shards. Elasticsearch can't
        /// reject incomplete scroll pages or running async searches, so use this with <see cref="PlainPaging"/>.
        /// </summary>
        internal static T RequireCompleteResults<T>(this T options, bool enabled = true) where T : ICommandOptions
        {
            return options.BuildOption(RequireCompleteResultsKey, enabled);
        }

        /// <summary>
        /// Starts at the first page and pages by offset, so the search leaves nothing open on the server. Clears the paging mode
        /// and position that the caller set or that a previous search left in the options, and doesn't start an async search.
        /// </summary>
        internal static T PlainPaging<T>(this T options) where T : ICommandOptions
        {
            options.Values.Remove(SnapshotPagingKey);
            options.Values.Remove(SnapshotPagingScrollIdKey);
            options.Values.Remove(SearchAfterQueryExtensions.SearchAfterKey);
            options.Values.Remove(SearchAfterQueryExtensions.SearchBeforeKey);
            return options.SearchAfterPaging(false).AsyncQueryEnabled(false).PageNumber(1);
        }

        public static T SnapshotPaging<T>(this T options) where T : ICommandOptions
        {
            return options.BuildOption(SnapshotPagingKey, true);
        }

        internal const string SnapshotPagingLifetimeKey = "@SnapshotPagingLifetime";

        public static T SnapshotPagingLifetime<T>(this T options, TimeSpan? snapshotLifetime) where T : ICommandOptions
        {
            if (snapshotLifetime.HasValue)
            {
                options.Values.Set(SnapshotPagingKey, true);
                options.Values.Set(SnapshotPagingLifetimeKey, snapshotLifetime.Value);
            }

            return options;
        }

        public static T SnapshotPagingScrollId<T>(this T options, string? scrollId) where T : ICommandOptions
        {
            if (scrollId != null)
            {
                options.Values.Set(SnapshotPagingKey, true);
                options.Values.Set(SnapshotPagingScrollIdKey, scrollId);
            }

            return options;
        }

        public static T SnapshotPagingScrollId<T>(this T options, IHaveData target) where T : ICommandOptions
        {
            string scrollId = target.GetScrollId()
                ?? throw new RepositoryException("ScrollId is required for snapshot paging but was not found in the target data.");

            options.Values.Set(SnapshotPagingKey, true);
            options.Values.Set(SnapshotPagingScrollIdKey, scrollId);

            return options;
        }
    }
}

namespace Foundatio.Repositories.Options
{
    public static class ReadElasticOptionsExtensions
    {
        internal const string ElasticIndexKey = "@ElasticIndex";
        public static T ElasticIndex<T>(this T options, IIndex index) where T : ICommandOptions
        {
            options.Values.Set(ElasticIndexKey, index);
            return options;
        }

        public static IIndex? GetElasticIndex(this ICommandOptions options)
        {
            return options.SafeGetOption<IIndex>(ElasticIndexKey);
        }

        public static ElasticMappingResolver? GetMappingResolver(this ICommandOptions options)
        {
            return options.GetElasticIndex()?.MappingResolver;
        }

        internal const string SupportsSoftDeletesKey = "@SupportsSoftDeletesKey";
        public static T SupportsSoftDeletes<T>(this T options, bool supportsSoftDeletes) where T : ICommandOptions
        {
            options.Values.Set(SupportsSoftDeletesKey, supportsSoftDeletes);
            return options;
        }

        public static bool SupportsSoftDeletes(this ICommandOptions options)
        {
            return options.SafeGetOption<bool>(SupportsSoftDeletesKey);
        }

        internal const string DocumentTypeKey = "@DocumentType";
        public static T DocumentType<T>(this T options, Type documentType) where T : ICommandOptions
        {
            options.Values.Set(DocumentTypeKey, documentType);
            return options;
        }

        public static Type? DocumentType(this ICommandOptions options)
        {
            return options.SafeGetOption<Type>(DocumentTypeKey);
        }

        internal const string ParentDocumentTypeKey = "@ParentDocumentType";
        public static T ParentDocumentType<T>(this T options, Type? parentDocumentType) where T : ICommandOptions
        {
            if (parentDocumentType != null)
                return options.BuildOption(ParentDocumentTypeKey, parentDocumentType);

            options.Values?.Remove(ParentDocumentTypeKey);

            return options;
        }

        public static Type ParentDocumentType(this ICommandOptions options)
        {
            return options.SafeGetOption<Type>(ParentDocumentTypeKey, typeof(object));
        }

        internal const string QueryFieldResolverKey = "@QueryFieldResolver";
        public static T QueryFieldResolver<T>(this T options, QueryFieldResolver rootAliasResolver) where T : ICommandOptions
        {
            options.Values.Set(QueryFieldResolverKey, rootAliasResolver);
            return options;
        }

        public static QueryFieldResolver? GetQueryFieldResolver(this ICommandOptions options)
        {
            return options.SafeGetOption<QueryFieldResolver>(QueryFieldResolverKey);
        }

        internal const string IncludeResolverKey = "@IncludeResolver";
        public static T IncludeResolver<T>(this T options, IncludeResolver includeResolver) where T : ICommandOptions
        {
            options.Values.Set(IncludeResolverKey, includeResolver);
            return options;
        }

        public static IncludeResolver? GetIncludeResolver(this ICommandOptions options)
        {
            return options.SafeGetOption<IncludeResolver>(IncludeResolverKey);
        }

        public static bool ShouldThrowOnMultiGetErrors(this ICommandOptions options)
        {
            return options.SafeGetOption<bool>(SetElasticOptionsExtensions.ThrowOnMultiGetErrorsKey, false);
        }

        internal static bool ShouldRequireCompleteResults(this ICommandOptions options)
        {
            return options.SafeGetOption<bool>(SetElasticOptionsExtensions.RequireCompleteResultsKey, false);
        }

        public static bool ShouldUseSnapshotPaging(this ICommandOptions options)
        {
            return options.SafeGetOption<bool>(SetElasticOptionsExtensions.SnapshotPagingKey, false);
        }

        public static bool HasSnapshotScrollId(this ICommandOptions options)
        {
            return options.SafeHasOption(SetElasticOptionsExtensions.SnapshotPagingScrollIdKey);
        }

        public static string? GetSnapshotScrollId(this ICommandOptions options)
        {
            return options.SafeGetOption<string?>(SetElasticOptionsExtensions.SnapshotPagingScrollIdKey, null);
        }

        public static bool HasSnapshotLifetime(this ICommandOptions options)
        {
            return options.SafeHasOption(SetElasticOptionsExtensions.SnapshotPagingLifetimeKey);
        }

        public static TimeSpan GetSnapshotLifetime(this ICommandOptions options)
        {
            return options.SafeGetOption<TimeSpan>(SetElasticOptionsExtensions.SnapshotPagingLifetimeKey, TimeSpan.FromMinutes(1));
        }

        public static Refresh GetRefreshMode(this ICommandOptions options, Consistency defaultMode = Consistency.Eventual)
        {
            return ToRefresh(options.GetConsistency(defaultMode));
        }

        public static bool ShouldTrackTotalHits(this ICommandOptions options)
        {
            return options.SafeGetOption<bool>(SetElasticOptionsExtensions.TrackTotalHitsKey, true);
        }

        private static Refresh ToRefresh(Consistency mode)
        {
            if (mode == Consistency.Immediate)
                return Refresh.True;
            if (mode == Consistency.Wait)
                return Refresh.WaitFor;

            return Refresh.False;
        }
    }
}
