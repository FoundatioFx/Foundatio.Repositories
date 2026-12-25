using System;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Bulk;
using Elastic.Transport.Products.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Extensions;

namespace Foundatio.Repositories.Elasticsearch;

/// <summary>The outcome of writing one document. When a call has several failures, the highest value is the one reported.</summary>
internal enum WriteStatus
{
    Succeeded,

    /// <summary>Any failure not listed below. The write may have been applied, for example when the request timed out.</summary>
    Failed,

    /// <summary>Elasticsearch turned the write away because of load, so it is safe to send again.</summary>
    Rejected,

    /// <summary>Nothing was written, because the index is blocked for writes. A reindex does that for a moment, until the alias points to the new index.</summary>
    Blocked,

    /// <summary>The ID is taken (create), or the stored document is not the version the write was based on.</summary>
    Conflict,

    /// <summary>The index has sequence numbers disabled, so Elasticsearch can't check the version.</summary>
    VersioningNotSupported
}

/// <summary>
/// What Elasticsearch did with one document of an add, save or remove. Results are matched to documents by position,
/// because the same ID can appear twice in one call, or in several indexes.
/// </summary>
internal readonly record struct WriteResult(WriteStatus Status, string? Error = null, Exception? Exception = null, ElasticDocumentVersion Version = default)
{
    /// <summary>The stored document may not be the cached one: a failed write can still have been applied, and a conflict means that something else wrote it.</summary>
    public bool IsStoredDocumentUnknown => Status is WriteStatus.Failed or WriteStatus.Conflict;

    /// <summary>A version-checked write found no document. Elasticsearch reports it as a conflict and only the reason tells them apart.</summary>
    public bool IsMissingDocument => Status is WriteStatus.Conflict && Error!.EndsWith("no document was found", StringComparison.Ordinal);

    public static WriteResult From(ElasticsearchResponse response, ElasticDocumentVersion version = default)
    {
        // The client also calls a 404 without an error body valid, but nothing was written.
        if (response.IsValidResponse && response.ApiCallDetails.HasSuccessfulStatusCode)
            return new WriteResult(WriteStatus.Succeeded, Version: version);

        var error = response.ElasticsearchServerError?.Error;
        var exception = response.OriginalException();
        return CreateFailure(response.ApiCallDetails.HttpStatusCode, error?.Type, error?.Reason ?? exception?.Message, exception);
    }

    /// <summary>Returns one result per operation, in request order.</summary>
    public static WriteResult[] From(BulkResponse response, int operationCount)
    {
        var results = new WriteResult[operationCount];
        if (response.Items is null || response.Items.Count != operationCount)
        {
            var failure = From(response);
            if (failure.Status is WriteStatus.Succeeded)
                failure = new WriteResult(WriteStatus.Failed, $"Elasticsearch returned {response.Items?.Count ?? 0} results for {operationCount} documents");

            Array.Fill(results, failure);
            return results;
        }

        int index = 0;
        foreach (var item in response.Items)
            results[index++] = From(item);

        return results;
    }

    private static WriteResult From(ResponseItem item)
    {
        return item.IsValid
            ? new WriteResult(WriteStatus.Succeeded, Version: item.GetElasticVersion())
            : CreateFailure(item.Status, item.Error?.Type, item.Error?.Reason, null);
    }

    private static WriteResult CreateFailure(int? httpStatus, string? errorType, string? reason, Exception? exception)
    {
        var status = httpStatus switch
        {
            400 when errorType is "o_c_c_not_supported_exception" or "occ_not_supported_exception" => WriteStatus.VersioningNotSupported,
            403 when errorType is "cluster_block_exception" && reason?.Contains("index write (api)") is true => WriteStatus.Blocked,
            409 => WriteStatus.Conflict,
            429 => WriteStatus.Rejected,
            // A gateway can also answer 503, after Elasticsearch may have applied the write.
            503 when errorType is not null => WriteStatus.Rejected,
            _ => WriteStatus.Failed
        };

        string message = errorType is null ? reason ?? $"HTTP status {httpStatus}" : $"[{httpStatus}] {errorType}: {reason}";
        return new WriteResult(status, message, exception);
    }
}
