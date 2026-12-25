using System;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    public static class TimeoutOptionsExtensions
    {
        internal const string QueryTimeoutKey = "@QueryTimeout";
        public static T Timeout<T>(this T options, TimeSpan timeout) where T : ICommandOptions
        {
            return options.BuildOption(QueryTimeoutKey, timeout);
        }

        internal const string RetryCountKey = "@RetryCount";
        /// <summary>
        /// Sets how many times a write is sent again after the first attempt fails in a way that is safe to retry. Defaults to 10.
        /// </summary>
        /// <param name="options">The options to change.</param>
        /// <param name="retryCount">The number of retries: <c>Retry(3)</c> makes up to four attempts, <c>Retry(0)</c> makes one.</param>
        /// <remarks>
        /// Adds, saves, removes and patches by ID retry documents that Elasticsearch rejected because of load (429 or 503) or because
        /// the index is blocked for writes, unless a save or remove checks the version. The first retry is always sent, the others only start within 30 seconds of the first
        /// request. Only patches retry a version conflict, because the document has to be read again first. One ID with a JSON, action or pipeline partial patch follows
        /// the repository's resilience policy instead, which can also try again after a lost response.
        /// </remarks>
        public static T Retry<T>(this T options, int retryCount) where T : ICommandOptions
        {
            return options.BuildOption(RetryCountKey, retryCount);
        }
    }
}

namespace Foundatio.Repositories.Options
{
    public static class ReadTimeoutOptionsExtensions
    {
        public static bool HasQueryTimeout(this ICommandOptions options)
        {
            return options.SafeHasOption(TimeoutOptionsExtensions.QueryTimeoutKey);
        }

        public static TimeSpan GetQueryTimeout(this ICommandOptions options)
        {
            return options.SafeGetOption<TimeSpan>(TimeoutOptionsExtensions.QueryTimeoutKey, TimeSpan.FromSeconds(1));
        }

        public static bool HasRetryCount(this ICommandOptions options)
        {
            return options.SafeHasOption(TimeoutOptionsExtensions.RetryCountKey);
        }

        public static int GetRetryCount(this ICommandOptions options, int defaultRetryCount = 10)
        {
            return options.SafeGetOption<int>(TimeoutOptionsExtensions.RetryCountKey, defaultRetryCount);
        }
    }
}
