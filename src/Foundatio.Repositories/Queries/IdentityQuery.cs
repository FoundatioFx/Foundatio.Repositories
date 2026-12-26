using System;
using System.Collections.Generic;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    public static class IdentityQueryExtensions
    {
        internal const string IdsKey = "@Ids";

        /// <summary>
        /// Limits the query to documents with the given ID. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T Id<T>(this T query, string id) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(IdsKey, id, StringComparer.Ordinal);
        }

        /// <summary>
        /// Limits the query to documents with the given IDs. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T Id<T>(this T query, params string[] ids) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(IdsKey, ids, StringComparer.Ordinal);
        }

        /// <summary>
        /// Limits the query to documents with the given IDs. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T Id<T>(this T query, IEnumerable<string> ids) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(IdsKey, ids, StringComparer.Ordinal);
        }

        internal const string OnlyIdsKey = "@OnlyIds";

        public static T OnlyIds<T>(this T query) where T : IRepositoryQuery
        {
            return query.BuildOption(OnlyIdsKey, true);
        }

        internal const string ExcludedIdsKey = "@ExcludedIds";

        /// <summary>
        /// Excludes documents with the given ID. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T ExcludedId<T>(this T query, string id) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(ExcludedIdsKey, id, StringComparer.Ordinal);
        }

        /// <summary>
        /// Excludes documents with the given IDs. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T ExcludedId<T>(this T query, params string[] ids) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(ExcludedIdsKey, ids, StringComparer.Ordinal);
        }

        /// <summary>
        /// Excludes documents with the given IDs. IDs are case-sensitive, as they are in Elasticsearch.
        /// </summary>
        public static T ExcludedId<T>(this T query, IEnumerable<string> ids) where T : IRepositoryQuery
        {
            return query.AddSetOptionValue(ExcludedIdsKey, ids, StringComparer.Ordinal);
        }
    }
}

namespace Foundatio.Repositories.Queries
{
    public static class ReadIdentityQueryExtensions
    {
        public static ISet<string> GetIds<T>(this T options) where T : IRepositoryQuery
        {
            return options.SafeGetSet<string>(IdentityQueryExtensions.IdsKey);
        }

        public static bool ShouldOnlyHaveIds<T>(this T options) where T : IRepositoryQuery
        {
            return options.SafeGetOption<bool>(IdentityQueryExtensions.OnlyIdsKey);
        }

        public static ISet<string> GetExcludedIds<T>(this T options) where T : IRepositoryQuery
        {
            return options.SafeGetSet<string>(IdentityQueryExtensions.ExcludedIdsKey);
        }
    }
}
