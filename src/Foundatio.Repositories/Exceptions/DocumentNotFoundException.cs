using System;
using System.Collections.Generic;
using System.Linq;

namespace Foundatio.Repositories.Exceptions;

/// <summary>Thrown when a requested document does not exist in the repository.</summary>
public class DocumentNotFoundException : DocumentException
{
    public DocumentNotFoundException() { }

    public DocumentNotFoundException(string id) : this([id]) { }

    /// <summary>Creates the exception for all documents that are missing. The message lists the first ten.</summary>
    public DocumentNotFoundException(IReadOnlyList<string> ids) : base(GetMessage(ids))
    {
        Id = ids.Count is 1 ? ids[0] : null;
        Ids = [.. ids];
    }

    /// <summary>The ID of the missing document, or <c>null</c> when several are missing. See <see cref="Ids"/>.</summary>
    public string? Id { get; }

    /// <summary>The IDs of all missing documents.</summary>
    public IReadOnlyList<string> Ids { get; } = [];

    private static string GetMessage(IReadOnlyList<string> ids)
    {
        ArgumentNullException.ThrowIfNull(ids);

        return ids.Count is 1
            ? $"Document \"{ids[0]}\" could not be found"
            : $"{ids.Count} documents could not be found (ids: {String.Join(", ", ids.Take(10))}{(ids.Count > 10 ? ", ..." : "")})";
    }
}
