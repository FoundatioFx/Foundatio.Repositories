using System;
using System.Linq;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Bulk;
using Elastic.Transport.Products.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Extensions;
using ErrorCause = Elastic.Clients.Elasticsearch.ErrorCause;

namespace Foundatio.Repositories.Elasticsearch;

/// <summary>The outcome of writing one document. When a call has several failures, the highest value is the one reported.</summary>
internal enum WriteStatus
{
    Succeeded,

    /// <summary>There is no document with this ID in the index and routing it was looked for.</summary>
    NotFound,

    /// <summary>Any failure not listed below. The write may have been applied, for example when the request timed out.</summary>
    Failed,

    /// <summary>Nothing was written, because of load or a document that couldn't be read, so it is safe to send again.</summary>
    Rejected,

    /// <summary>Nothing was written, because the index is blocked for writes. A reindex does that for a moment, until the alias points to the new index.</summary>
    Blocked,

    /// <summary>The ID is taken (create), or the stored document is not the version the write was based on.</summary>
    Conflict,

    /// <summary>The index has sequence numbers disabled, so Elasticsearch can't check the version.</summary>
    VersioningNotSupported
}

/// <summary>
/// What Elasticsearch did with one document of an add, save, patch or remove. Results are matched to documents by position,
/// because the same ID can appear twice in one call, or in several indexes.
/// </summary>
internal readonly record struct WriteResult(WriteStatus Status, string? Error = null, Exception? Exception = null, ElasticDocumentVersion Version = default)
{
    /// <summary>Nothing was written, because a patch didn't change the document or the document to remove was already gone.</summary>
    public bool IsNoop { get; init; }

    /// <summary>The stored document may not be the cached one: a failed write can still have been applied, and a conflict means that something else wrote it.</summary>
    public bool IsStoredDocumentUnknown => Status is WriteStatus.Failed or WriteStatus.Conflict;

    /// <summary>No index or alias has the name that was used, so the document can still be in an index with another name.</summary>
    public bool IsMissingIndex => Status is WriteStatus.NotFound && Error?.Contains("index_not_found_exception", StringComparison.Ordinal) is true;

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
        if (GetFailure(response, response.Items?.Count, operationCount) is { } failure)
        {
            Array.Fill(results, failure);
            return results;
        }

        int index = 0;
        foreach (var item in response.Items!)
            results[index++] = From(item);

        return results;
    }

    /// <summary>Returns the failure of the whole request when the response doesn't have one item per operation, otherwise null.</summary>
    public static WriteResult? GetFailure(ElasticsearchResponse response, int? itemCount, int operationCount)
    {
        if (itemCount == operationCount)
            return null;

        var failure = From(response);
        return failure.Status is WriteStatus.Succeeded
            ? new WriteResult(WriteStatus.Failed, $"Elasticsearch returned {itemCount ?? 0} results for {operationCount} documents")
            : failure;
    }

    /// <summary>Returns the result of an update by query for a single ID.</summary>
    public static WriteResult From(UpdateByQueryResponse response)
    {
        if (response.Failures?.FirstOrDefault() is { } failure)
            return CreateFailure(failure.Status, failure.Cause?.Type, GetReason(failure.Cause), response.OriginalException());

        var result = From((ElasticsearchResponse)response);
        if (result.Status is not WriteStatus.Succeeded)
            return result;

        if (response.VersionConflicts > 0)
            return new WriteResult(WriteStatus.Conflict, "The document changed after the update by query found it");

        if (response.Total is null or 0)
            return new WriteResult(WriteStatus.NotFound);

        return result with { IsNoop = response.Updated is null or 0 && response.Deleted is null or 0 };
    }

    /// <summary>Returns why a multi get didn't return a document. It has no error when the document doesn't exist.</summary>
    public static WriteResult FromReadError(ErrorCause? error)
    {
        return error is null ? new WriteResult(WriteStatus.NotFound) : CreateFailure(null, error.Type, GetReason(error), null);
    }

    private static WriteResult From(ResponseItem item)
    {
        return item.IsValid
            ? new WriteResult(WriteStatus.Succeeded, Version: item.GetElasticVersion()) { IsNoop = item.Result is "noop" or "not_found" }
            : CreateFailure(item.Status, item.Error?.Type, GetReason(item.Error), null);
    }

    /// <summary>Adds the innermost cause, because a failed script or mapping only says so in the outer reason.</summary>
    private static string? GetReason(ErrorCause? error)
    {
        var cause = error?.CausedBy;
        while (cause?.CausedBy is not null)
            cause = cause.CausedBy;

        return cause is null ? error?.Reason : $"{error!.Reason}: {cause.Reason}";
    }

    private static WriteResult CreateFailure(int? httpStatus, string? errorType, string? reason, Exception? exception)
    {
        var status = httpStatus switch
        {
            _ when errorType is "document_missing_exception" or "index_not_found_exception" => WriteStatus.NotFound,
            400 when errorType is "o_c_c_not_supported_exception" or "occ_not_supported_exception" => WriteStatus.VersioningNotSupported,
            403 when errorType is "cluster_block_exception" && reason?.Contains("index write (api)") is true => WriteStatus.Blocked,
            409 => WriteStatus.Conflict,
            429 => WriteStatus.Rejected,
            // The documents of a multi get have an error without a status.
            null when errorType is "es_rejected_execution_exception" or "no_shard_available_action_exception" => WriteStatus.Rejected,
            // A gateway can also answer 503, after Elasticsearch may have applied the write.
            503 when errorType is not null => WriteStatus.Rejected,
            _ => WriteStatus.Failed
        };

        string message = (httpStatus, errorType) switch
        {
            (_, null) => reason ?? $"HTTP status {httpStatus}",
            (null, _) => $"{errorType}: {reason}",
            _ => $"[{httpStatus}] {errorType}: {reason}"
        };
        return new WriteResult(status, message, exception);
    }
}
