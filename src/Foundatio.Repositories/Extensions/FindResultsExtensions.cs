using System;
using Foundatio.Repositories.Exceptions;
using Foundatio.Utility;

namespace Foundatio.Repositories.Extensions;

public static class FindResultsExtensions
{
    public static string? GetAsyncQueryId(this IHaveData results)
    {
        return results.Data.GetString(AsyncQueryDataKeys.AsyncQueryId);
    }

    /// <summary>
    /// Whether the query completed successfully or was interrupted (will also be true while the query is still running)
    /// </summary>
    public static bool IsAsyncQueryPartial(this IHaveData results)
    {
        return results.Data.GetBoolean(AsyncQueryDataKeys.IsPartial, false);
    }

    /// <summary>
    /// Whether the query is still running
    /// </summary>
    public static bool IsAsyncQueryRunning(this IHaveData results)
    {
        return results.Data.GetBoolean(AsyncQueryDataKeys.IsRunning, false);
    }

    /// <summary>
    /// Throws a <see cref="DocumentException"/> if the query is still running, because its missing documents look like the end of the results.
    /// </summary>
    public static void ThrowIfAsyncQueryIsRunning(this IHaveData results)
    {
        ArgumentNullException.ThrowIfNull(results);

        // The query isn't canceled, because that can also fail an identical search that waits for the same cached result.
        if (results.IsAsyncQueryRunning())
            throw new DocumentException($"The async query for this page is still running after the wait time. Use a longer async query wait time to page through the results. Query ID: {results.GetAsyncQueryId()}");
    }
}

public static class AsyncQueryDataKeys
{
    public const string AsyncQueryId = "@AsyncQueryId";
    public const string IsRunning = "@IsRunning";
    public const string IsPartial = "@IsPending";
}
