using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Repositories.Models;
using Foundatio.Utility;

namespace Foundatio.Repositories;

/// <summary>
/// Provides full CRUD (Create, Read, Update, Delete) operations for documents of type <typeparamref name="T"/>.
/// </summary>
/// <typeparam name="T">The document type, which must implement <see cref="IIdentity"/>.</typeparam>
/// <remarks>
/// <para>
/// <see cref="RemoveAsync(Id, ICommandOptions)"/> performs a hard delete, permanently removing the document.
/// To soft delete a document, set <see cref="ISupportSoftDeletes.IsDeleted"/> to <c>true</c> and call
/// <see cref="SaveAsync(T, ICommandOptions)"/>. When a document's <c>IsDeleted</c> changes from <c>false</c>
/// to <c>true</c>, the repository publishes a <see cref="ChangeType.Removed"/> change notification.
/// </para>
/// </remarks>
public interface IRepository<T> : IReadOnlyRepository<T> where T : class, IIdentity, new()
{
    /// <summary>
    /// Adds a new document to the repository.
    /// </summary>
    /// <param name="document">The document to add.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <returns>The added document with any generated fields populated (e.g., Id).</returns>
    /// <exception cref="Exceptions.DuplicateDocumentException">Thrown when a document with the same ID already exists.</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when the Elasticsearch request fails.</exception>
    Task<T> AddAsync(T document, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="AddAsync(T, CommandOptionsDescriptor{T})"/>
    Task<T> AddAsync(T document, ICommandOptions? options = null);

    /// <summary>
    /// Adds multiple documents to the repository.
    /// </summary>
    /// <param name="documents">The documents to add.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <exception cref="Exceptions.DuplicateDocumentException">Thrown when every document that failed has an ID that already exists. Successfully added documents are still cached and notified.</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when the Elasticsearch request fails, or when at least one document failed for a reason other than its ID.</exception>
    Task AddAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="AddAsync(IEnumerable{T}, CommandOptionsDescriptor{T})"/>
    Task AddAsync(IEnumerable<T> documents, ICommandOptions? options = null);

    /// <summary>
    /// Saves changes to an existing document, or adds it if it doesn't exist.
    /// </summary>
    /// <param name="document">The document to save.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <returns>The saved document.</returns>
    /// <exception cref="Exceptions.VersionConflictDocumentException">Thrown when the document version conflicts with the stored version (optimistic concurrency).</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when the Elasticsearch request fails.</exception>
    Task<T> SaveAsync(T document, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="SaveAsync(T, CommandOptionsDescriptor{T})"/>
    Task<T> SaveAsync(T document, ICommandOptions? options = null);

    /// <summary>
    /// Saves changes to multiple existing documents.
    /// </summary>
    /// <param name="documents">The documents to save.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <exception cref="Exceptions.VersionConflictDocumentException">Thrown when any document has a version conflict. Successfully saved documents are still cached and notified.</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when the Elasticsearch request fails.</exception>
    Task SaveAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="SaveAsync(IEnumerable{T}, CommandOptionsDescriptor{T})"/>
    Task SaveAsync(IEnumerable<T> documents, ICommandOptions? options = null);

    /// <summary>
    /// Applies a patch operation to a document.
    /// </summary>
    /// <param name="id">The identifier of the document to patch.</param>
    /// <param name="operation">The patch operation to apply (e.g., <see cref="PartialPatch"/>, <see cref="JsonPatch"/>, <see cref="ScriptPatch"/>).</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <returns>
    /// <c>true</c> if the document was modified; <c>false</c> if the operation was a no-op.
    /// <list type="bullet">
    /// <item><see cref="PartialPatch"/>: Elasticsearch's automatic <c>detect_noop</c> determines the result. Note that automatic date tracking injects <c>UpdatedUtc</c>, which typically prevents noop detection.</item>
    /// <item><see cref="ScriptPatch"/>: Only a no-op when the script explicitly sets <c>ctx.op = 'noop'</c>.</item>
    /// <item><see cref="ActionPatch{T}"/>: Returns <c>false</c> when all <see cref="ActionPatch{T}.Actions"/> return <c>false</c>, or when there are no actions. The <c>Action{T}</c> overload always assumes modification.</item>
    /// <item><see cref="JsonPatch"/>: Always returns <c>true</c> (uses get-modify-reindex). Empty operations return <c>false</c>.</item>
    /// </list>
    /// </returns>
    /// <exception cref="System.ArgumentException">Thrown when the ID is empty.</exception>
    /// <exception cref="Exceptions.DocumentNotFoundException">Thrown when the document does not exist.</exception>
    /// <exception cref="Exceptions.VersionConflictDocumentException">Thrown when the document version conflicts (HTTP 409).</exception>
    /// <exception cref="Exceptions.DocumentValidationException">Thrown when an <see cref="ActionPatch{T}"/> leaves the document invalid.</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when the Elasticsearch request fails.</exception>
    /// <remarks>
    /// <para><b>Cache invalidation:</b> <see cref="ActionPatch{T}"/> uses document-based cache invalidation
    /// (the modified <typeparamref name="T"/> is passed to <c>InvalidateCacheAsync</c>), so custom cache key
    /// overrides work correctly. All other patch types use ID-based invalidation only.</para>
    /// </remarks>
    Task<bool> PatchAsync(Id id, IPatchOperation operation, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="PatchAsync(Id, IPatchOperation, CommandOptionsDescriptor{T})"/>
    Task<bool> PatchAsync(Id id, IPatchOperation operation, ICommandOptions? options = null);

    /// <summary>
    /// Applies a patch operation to multiple documents.
    /// </summary>
    /// <param name="ids">The identifiers of the documents to patch.</param>
    /// <param name="operation">The patch operation to apply.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <returns>The number of documents actually modified (excludes no-ops).</returns>
    /// <exception cref="System.ArgumentException">Thrown when an ID is empty.</exception>
    /// <exception cref="Exceptions.DocumentNotFoundException">Thrown when the only failures are documents that do not exist.</exception>
    /// <exception cref="Exceptions.VersionConflictDocumentException">Thrown when a document still conflicts after the retries.</exception>
    /// <exception cref="Exceptions.DocumentValidationException">Thrown when an <see cref="ActionPatch{T}"/> leaves a document invalid.</exception>
    /// <exception cref="Exceptions.DocumentException">Thrown when patching a document fails for another reason.</exception>
    /// <remarks>
    /// <para>A document that fails does not stop the others. The exception is thrown after they are patched, invalidated in the
    /// cache and notified. An ID that is listed twice is patched once. If the patch itself throws or an <see cref="ActionPatch{T}"/>
    /// leaves a document invalid, nothing in that batch is written, except by an earlier attempt, and the call stops. It also stops
    /// when Elasticsearch still rejects documents after the retries. The exception of an event handler is logged, and only thrown
    /// when every document was patched.</para>
    /// <para><see cref="JsonPatch"/> and <see cref="ActionPatch{T}"/> only patch documents that the repository's
    /// query filters, such as <c>BeforeQuery</c> handlers, let through, and report the others as not found. Other patches by ID only
    /// apply the filters when they have to search for the document, for example for a child ID without its routing.</para>
    /// <para><see cref="JsonPatch"/> and <see cref="ActionPatch{T}"/> skip soft-deleted documents unless the options
    /// include them.</para>
    /// <para><b>Cache invalidation:</b> <see cref="ActionPatch{T}"/> and bulk <see cref="JsonPatch"/> use
    /// document-based cache invalidation. <see cref="ScriptPatch"/> and <see cref="PartialPatch"/> use
    /// ID-based invalidation only (the modified document is not available client-side).</para>
    /// </remarks>
    Task<long> PatchAsync(Ids ids, IPatchOperation operation, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="PatchAsync(Ids, IPatchOperation, CommandOptionsDescriptor{T})"/>
    Task<long> PatchAsync(Ids ids, IPatchOperation operation, ICommandOptions? options = null);

    /// <summary>
    /// Permanently removes a document from the repository (hard delete).
    /// </summary>
    /// <param name="id">The identifier of the document to remove.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <exception cref="System.ArgumentException">Thrown when the ID is empty.</exception>
    Task RemoveAsync(Id id, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="RemoveAsync(Id, CommandOptionsDescriptor{T})"/>
    Task RemoveAsync(Id id, ICommandOptions? options = null);

    /// <summary>
    /// Permanently removes multiple documents from the repository (hard delete).
    /// </summary>
    /// <param name="ids">The identifiers of the documents to remove.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    Task RemoveAsync(Ids ids, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="RemoveAsync(Ids, CommandOptionsDescriptor{T})"/>
    Task RemoveAsync(Ids ids, ICommandOptions? options = null);

    /// <summary>
    /// Permanently removes a document from the repository (hard delete).
    /// </summary>
    /// <param name="document">The document to remove.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <remarks>
    /// An <see cref="IVersioned"/> document is removed only if the stored document still has the same version, unless
    /// <c>SkipVersionCheck()</c> is set or the document has no version. Removing a document that is already gone succeeds.
    /// </remarks>
    /// <exception cref="Exceptions.VersionConflictDocumentException">The stored document changed after this one was read.</exception>
    Task RemoveAsync(T document, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="RemoveAsync(T, CommandOptionsDescriptor{T})"/>
    Task RemoveAsync(T document, ICommandOptions? options = null);

    /// <summary>
    /// Permanently removes multiple documents from the repository (hard delete).
    /// </summary>
    /// <param name="documents">The documents to remove.</param>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <remarks>
    /// An <see cref="IVersioned"/> document is removed only if the stored document still has the same version, unless
    /// <c>SkipVersionCheck()</c> is set or the document has no version. Removing a document that is already gone succeeds.
    /// </remarks>
    /// <exception cref="Exceptions.VersionConflictDocumentException">A stored document changed after it was read. The other documents are removed.</exception>
    Task RemoveAsync(IEnumerable<T> documents, CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="RemoveAsync(IEnumerable{T}, CommandOptionsDescriptor{T})"/>
    Task RemoveAsync(IEnumerable<T> documents, ICommandOptions? options = null);

    /// <summary>
    /// Permanently removes all documents from the repository (hard delete).
    /// </summary>
    /// <param name="options">Options to control caching, notifications, and other behaviors.</param>
    /// <returns>The number of documents removed.</returns>
    Task<long> RemoveAllAsync(CommandOptionsDescriptor<T>? options);

    /// <inheritdoc cref="RemoveAllAsync(CommandOptionsDescriptor{T})"/>
    Task<long> RemoveAllAsync(ICommandOptions? options = null);

    /// <summary>
    /// Event raised before documents are added to the repository.
    /// </summary>
    AsyncEvent<DocumentsEventArgs<T>> DocumentsAdding { get; }

    /// <summary>
    /// Event raised after documents have been added to the repository.
    /// </summary>
    AsyncEvent<DocumentsEventArgs<T>> DocumentsAdded { get; }

    /// <summary>
    /// Event raised before documents are saved to the repository.
    /// </summary>
    AsyncEvent<ModifiedDocumentsEventArgs<T>> DocumentsSaving { get; }

    /// <summary>
    /// Event raised after documents have been saved to the repository.
    /// </summary>
    AsyncEvent<ModifiedDocumentsEventArgs<T>> DocumentsSaved { get; }

    /// <summary>
    /// Event raised before documents are removed from the repository.
    /// </summary>
    AsyncEvent<DocumentsEventArgs<T>> DocumentsRemoving { get; }

    /// <summary>
    /// Event raised after documents have been removed from the repository.
    /// </summary>
    AsyncEvent<DocumentsEventArgs<T>> DocumentsRemoved { get; }

    /// <summary>
    /// Event raised before any document change (add, save, or remove) is persisted.
    /// </summary>
    AsyncEvent<DocumentsChangeEventArgs<T>> DocumentsChanging { get; }

    /// <summary>
    /// Event raised after any document change (add, save, or remove) has been persisted.
    /// </summary>
    AsyncEvent<DocumentsChangeEventArgs<T>> DocumentsChanged { get; }
}
