using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;
using Tasks = Elastic.Clients.Elasticsearch.Tasks;

namespace Foundatio.Repositories.Elasticsearch;

public abstract partial class ElasticRepositoryBase<T>
{
    private static bool IsQueryWriteOutcomeUnknown(WriteItemResult result) =>
        result.Outcome is WriteOutcome.Fatal && result.Status is null or (>= 200 and < 300) or 408 or >= 500;

    private static string? GetQueryFailureReason(bool? timedOut, IReadOnlyCollection<BulkIndexByScrollFailure>? failures, byte[]? responseBody)
    {
        if (TaskResponseFailures.GetCancellationReason(responseBody) is { } cancellationReason)
            return $"The query was canceled before all matching documents were processed: {cancellationReason}";

        if (timedOut is true)
            return "The query timed out before all matching documents were processed.";

        if (failures is not { Count: > 0 })
            return null;

        var descriptions = failures.Select(f => $"{f.Index}/{f.Id}: {f.Cause.Type} - {f.Cause.Reason}").ToList();
        return $"The query completed with {failures.Count} failures: {TaskResponseFailures.Summarize(descriptions)}";
    }

}
