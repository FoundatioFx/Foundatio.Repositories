using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Security;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

internal static class IndexCompatibilityReader
{
    public static async Task<IReadOnlyCollection<IndexCompatibilityInfo>> ReadAsync(ElasticsearchClient client, IEnumerable<IIndex> indexes, ILogger logger, CancellationToken cancellationToken)
    {
        var configuredIndexes = indexes.Select(Index.GetNamingRules).ToList();
        if (configuredIndexes.Count is 0)
            return [];

        await EnsureIndexesAreVisibleAsync(client, configuredIndexes, logger, cancellationToken).AnyContext();
        int serverMajor = await GetServerMajorAsync(client, logger, cancellationToken).AnyContext();

        // Two configured indexes can resolve to the same physical index.
        var results = new Dictionary<string, IndexCompatibilityInfo>(StringComparer.Ordinal);
        foreach (var index in configuredIndexes)
        {
            foreach (var (name, state) in await GetIndexStatesAsync(client, index, logger, cancellationToken).AnyContext())
            {
                bool isInUse = String.Equals(name, index.Name) || state.Aliases?.ContainsKey(index.Name) is true;
                // Unlike a delete, a report can include a copy with any name, as long as it has the original name as an alias.
                if (!isInUse && !index.OwnsIndex(name, state.Aliases?.Keys) && state.Aliases?.Keys.Any(a => index.OwnsIndex(a, state.Aliases.Keys)) is not true)
                    continue;

                if (!Int32.TryParse(state.Settings?.Index?.Version?.Created, out int createdVersion))
                    throw new RepositoryException($"Elasticsearch did not report the version that created index {name}.");

                results[name] = new IndexCompatibilityInfo
                {
                    Name = name,
                    CreatedMajor = createdVersion / 1_000_000,
                    ServerMajor = serverMajor
                };
            }
        }

        return results.Values;
    }

    // The name finds the index in use, whatever that index is called. The pattern finds the versions and partitions.
    private static string[] GetRequestedNames(Index index) =>
        String.Equals(index.PhysicalIndexPattern, index.Name) ? [index.Name] : [index.Name, index.PhysicalIndexPattern];

    /// <summary>
    /// Elasticsearch leaves indexes that the credentials cannot see out of a wildcard response without an error, so a missing
    /// privilege would look like a clean result.
    /// </summary>
    private static async Task EnsureIndexesAreVisibleAsync(ElasticsearchClient client, IEnumerable<Index> indexes, ILogger logger, CancellationToken cancellationToken)
    {
        string[] names = indexes.SelectMany(GetRequestedNames).Distinct().ToArray();
        var response = await client.Security.HasPrivilegesAsync(d => d
            .Index(i => i.Names(names).Privileges(IndexPrivilege.ViewIndexMetadata)), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        // The endpoint does not exist when security is disabled, and then nothing is hidden.
        if (response.ApiCallDetails.HttpStatusCode is 400)
        {
            logger.LogRequest(response);
            return;
        }

        if (!response.IsValidResponse)
        {
            logger.LogErrorRequest(response, "Error checking the privileges on {Indexes}", names);
            throw new RepositoryException(response.GetErrorMessage($"Error checking the privileges on {String.Join(", ", names)}"), response.OriginalException());
        }

        logger.LogRequest(response);
        if (response.HasAllRequested)
            return;

        var hidden = response.Index.Where(i => i.Value.Values.Any(isGranted => !isGranted)).Select(i => i.Key.ToString());
        throw new RepositoryException($"The result would be incomplete, because the credentials need the view_index_metadata privilege on {String.Join(", ", hidden)}.");
    }

    private static async Task<int> GetServerMajorAsync(ElasticsearchClient client, ILogger logger, CancellationToken cancellationToken)
    {
        var response = await client.InfoAsync(cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        if (!response.IsValidResponse)
        {
            logger.LogErrorRequest(response, "Error getting the Elasticsearch server version");
            throw new RepositoryException(response.GetErrorMessage("Error getting the Elasticsearch server version"), response.OriginalException());
        }

        logger.LogRequest(response);
        if (!Int32.TryParse(response.Version.Number.Split('.')[0], out int major))
            throw new RepositoryException($"Unable to parse the Elasticsearch server version {response.Version.Number}.");

        return major;
    }

    private static async Task<IReadOnlyDictionary<string, IndexState>> GetIndexStatesAsync(ElasticsearchClient client, Index index, ILogger logger, CancellationToken cancellationToken)
    {
        string names = String.Join(",", GetRequestedNames(index));
        var response = await client.Indices.GetAsync(Indices.Parse(names), d => d
            .Features(Feature.Aliases, Feature.Settings)
            .ExpandWildcards(ExpandWildcard.All)
            .IgnoreUnavailable(), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        if (!response.IsValidResponse)
        {
            logger.LogErrorRequest(response, "Error getting the created versions of indexes matching {Indexes}", names);
            throw new RepositoryException(response.GetErrorMessage($"Error getting the created versions of indexes matching {names}"), response.OriginalException());
        }

        logger.LogRequest(response);
        return response.Indices;
    }
}
