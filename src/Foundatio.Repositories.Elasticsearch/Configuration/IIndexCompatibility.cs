using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

/// <summary>
/// Reports which physical indexes must be reindexed before the next Elasticsearch major upgrade.
/// </summary>
public interface IIndexCompatibility : IIndex
{
    /// <summary>
    /// Gets the Elasticsearch major version that created each physical index behind this index. The check is read-only,
    /// is never run by the library itself, and sends two requests regardless of the number of physical indexes.
    /// </summary>
    /// <remarks>
    /// Includes every index that has <see cref="IIndex.Name"/> as an alias, whatever that index is called, as well as retained
    /// schema versions, expired partitions, reindex error indexes, closed and hidden indexes, and replacement indexes that
    /// use the original index name as an alias. Requires the <c>monitor</c> cluster privilege and the
    /// <c>view_index_metadata</c> privilege on <see cref="IIndex.Name"/> and on the versioned index names. For versioned and
    /// time-series indexes, Elasticsearch silently leaves out what the credentials cannot see, so the result can be incomplete.
    /// </remarks>
    /// <param name="cancellationToken">The token used to cancel the requests.</param>
    /// <returns>One result per visible physical index, or an empty collection when there are none.</returns>
    /// <exception cref="Foundatio.Repositories.Exceptions.RepositoryException">Elasticsearch rejected a request or did not report a version.</exception>
    Task<IReadOnlyCollection<IndexCompatibilityInfo>> GetIndexCompatibilityAsync(CancellationToken cancellationToken = default);
}
