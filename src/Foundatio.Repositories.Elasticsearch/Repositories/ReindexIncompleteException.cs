using System;
using Foundatio.Repositories.Exceptions;

namespace Foundatio.Repositories.Elasticsearch;

/// <summary>
/// Thrown when a reindex could not copy every document. The old index is never deleted in this case.
/// </summary>
public class ReindexIncompleteException : RepositoryException
{
    public ReindexIncompleteException(string oldIndex, string newIndex, string reason, Exception? innerException = null)
        : base($"Reindex of {oldIndex} -> {newIndex} did not complete: {reason}", innerException)
    {
        OldIndex = oldIndex;
        NewIndex = newIndex;
        Reason = reason;
    }

    /// <summary>The index the documents were copied from.</summary>
    public string OldIndex { get; }

    /// <summary>The index the documents were copied to. It may be missing documents.</summary>
    public string NewIndex { get; }

    /// <summary>Why the reindex did not complete.</summary>
    public string Reason { get; }

    internal bool MayHaveMovedAliases { get; init; }
}
