using System;

namespace Foundatio.Repositories.Elasticsearch.Utility;

/// <summary>Exponential backoff with jitter, shared by every retry of an operation Elasticsearch rejected under load.</summary>
internal static class RetryDelay
{
    // 2^30 already exceeds any useful delay; clamping keeps Math.Pow and the TimeSpan conversion in range.
    private const int MaxExponent = 30;

    /// <summary>
    /// Returns <paramref name="baseDelay"/> doubled for each attempt after the first, with +/-25% jitter, capped at
    /// <paramref name="maxDelay"/>.
    /// </summary>
    /// <remarks>
    /// Jitter keeps operations that failed together, because of a cluster-wide condition, from retrying in lockstep.
    /// Attempts below 1 are treated as the first attempt.
    /// </remarks>
    public static TimeSpan Get(int attempt, TimeSpan baseDelay, TimeSpan maxDelay)
    {
        int exponent = Math.Clamp(attempt, 1, MaxExponent) - 1;
        double milliseconds = Math.Min(baseDelay.TotalMilliseconds * Math.Pow(2, exponent), maxDelay.TotalMilliseconds * 2);
        double jittered = milliseconds * (0.75 + 0.5 * Random.Shared.NextDouble());
        var delay = TimeSpan.FromMilliseconds(Math.Max(0, jittered));
        return delay > maxDelay ? maxDelay : delay;
    }
}
