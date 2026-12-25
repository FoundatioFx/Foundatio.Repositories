using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

internal static class IndexCompatibilityReader
{
    public static async Task<IReadOnlyCollection<IndexCompatibilityInfo>> ReadAsync(Index index, CancellationToken cancellationToken)
    {
        int serverMajor = await GetServerMajorAsync(index, cancellationToken).AnyContext();

        // The name finds the index in use, whatever that index is called. IgnoreUnavailable keeps a missing alias from hiding the
        // retained indexes. A single name doesn't need it, and there it would report a forbidden index as missing.
        bool isWildcard = index.PhysicalIndexPattern != index.Name;
        string pattern = isWildcard ? $"{index.Name},{index.PhysicalIndexPattern}" : index.Name;
        var response = await index.Configuration.Client.Indices.GetAsync(Indices.Parse(pattern), d => d
            .Features(Feature.Aliases, Feature.Settings)
            .ExpandWildcards(ExpandWildcard.All)
            .IgnoreUnavailable(isWildcard), cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        if (response.ElasticsearchServerError?.Status is 404)
        {
            index.Logger.LogRequest(response);
            return [];
        }

        if (!response.IsValidResponse)
        {
            index.Logger.LogErrorRequest(response, "Error getting the created versions of indexes matching {Pattern}", pattern);
            throw new RepositoryException(response.GetErrorMessage($"Error getting the created versions of indexes matching {pattern}"), response.OriginalException());
        }

        index.Logger.LogRequest(response);

        var results = new List<IndexCompatibilityInfo>(response.Indices.Count);
        foreach (var (name, state) in response.Indices)
        {
            bool isInUse = name == index.Name || state.Aliases?.ContainsKey(index.Name) is true;

            // The Upgrade Assistant replaces an index with a renamed copy and turns the original name into an alias.
            if (!isInUse && !index.IsPhysicalIndexName(name) && state.Aliases?.Keys.Any(alias => index.IsPhysicalIndexName(alias)) is not true)
                continue;

            if (!Int32.TryParse(state.Settings?.Index?.Version?.Created, out int createdVersion))
                throw new RepositoryException($"Elasticsearch did not report the version that created index {name}.");

            results.Add(new IndexCompatibilityInfo
            {
                Name = name,
                CreatedMajor = createdVersion / 1_000_000,
                ServerMajor = serverMajor
            });
        }

        return results;
    }

    private static async Task<int> GetServerMajorAsync(Index index, CancellationToken cancellationToken)
    {
        var response = await index.Configuration.Client.InfoAsync(cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        if (!response.IsValidResponse)
        {
            index.Logger.LogErrorRequest(response, "Error getting the Elasticsearch server version");
            throw new RepositoryException(response.GetErrorMessage("Error getting the Elasticsearch server version"), response.OriginalException());
        }

        index.Logger.LogRequest(response);
        if (!Int32.TryParse(response.Version.Number.Split('.')[0], out int major))
            throw new RepositoryException($"Unable to parse the Elasticsearch server version {response.Version.Number}.");

        return major;
    }
}
