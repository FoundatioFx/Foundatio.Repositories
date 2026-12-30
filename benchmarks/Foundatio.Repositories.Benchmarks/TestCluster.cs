using System;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;

namespace Foundatio.Repositories.Benchmarks;

/// <summary>
/// Guard for benchmarks that send requests to Elasticsearch. Benchmarks that run in process don't need it.
/// </summary>
public static class TestCluster
{
    /// <summary>The <c>cluster.name</c> a disposable Elasticsearch server must be started with before a benchmark may use it.</summary>
    public const string Name = "foundatio-repositories-tests";

    /// <summary>
    /// Throws unless the cluster behind <paramref name="client"/> has the test cluster name. Call it in
    /// <c>[GlobalSetup]</c> before the first request, so a benchmark can never write to any other cluster.
    /// </summary>
    public static async Task EnsureTestClusterAsync(ElasticsearchClient client)
    {
        var response = await client.InfoAsync();
        if (response.IsValidResponse && String.Equals(response.ClusterName, Name, StringComparison.Ordinal))
            return;

        string found = response.IsValidResponse ? $"found '{response.ClusterName}'" : "it could not be identified";
        throw new InvalidOperationException($"Benchmarks only run against a disposable Elasticsearch cluster started with 'cluster.name={Name}', but {found}.");
    }
}
