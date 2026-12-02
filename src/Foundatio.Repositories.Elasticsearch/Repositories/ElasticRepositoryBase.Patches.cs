using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.MGet;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch;

public abstract partial class ElasticRepositoryBase<T>
{
    /// <summary>Returns the multi-get items in request order, or <c>null</c> items when the request failed as a whole.</summary>
    private async Task<(MultiGetResponse<T> Response, IReadOnlyList<MultiGetItem<T>>? Items)> MultiGetAsync(IReadOnlyList<(DocumentKey Key, string? Routing)> documents, ICommandOptions options, CancellationToken cancellationToken)
    {
        var operations = documents.Select(d => new MultiGetOperation(d.Key.Id) { Index = d.Key.Index, Routing = ToRouting(d.Routing) }).ToList();
        var request = new MultiGetRequestDescriptor().Docs(operations).RequestConfiguration(r => r.ThrowExceptions(false));
        var response = await _client.MultiGetAsync<T>(request, cancellationToken).AnyContext();
        _logger.LogRequest(response, options.GetQueryLogLevel());
        if (!response.IsValidResponse || response.Docs.Count != documents.Count)
            return (response, null);

        return (response, response.ToMultiGetItems());
    }

}
