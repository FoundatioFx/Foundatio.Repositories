using System;

namespace Foundatio.Repositories.Exceptions;

/// <summary>
/// Thrown when a patch, or a save or remove of a document from an add, save or search, has to check the document's version, but its index has sequence numbers disabled
/// (<c>index.disable_sequence_numbers: true</c>, the default for new time series data streams since Elasticsearch 9.4).
/// </summary>
/// <remarks>Store <c>IVersioned</c> documents in an index with sequence numbers, or use <c>SkipVersionCheck()</c>.</remarks>
public class DocumentVersioningNotSupportedException : DocumentException
{
    public DocumentVersioningNotSupportedException() : base() { }
    public DocumentVersioningNotSupportedException(string message) : base(message) { }
    public DocumentVersioningNotSupportedException(string message, Exception? innerException) : base(message, innerException) { }
}
