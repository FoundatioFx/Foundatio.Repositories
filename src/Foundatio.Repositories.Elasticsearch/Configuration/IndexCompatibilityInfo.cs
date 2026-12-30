namespace Foundatio.Repositories.Elasticsearch.Configuration;

/// <summary>
/// Describes the Elasticsearch major version that created a physical index.
/// </summary>
public record IndexCompatibilityInfo
{
    /// <summary>
    /// The physical index name, which can differ from the configured name (e.g. <c>employees-v1</c> or <c>logs-v1-2024.01.15</c>).
    /// </summary>
    public required string Name { get; init; }

    /// <summary>
    /// The Elasticsearch major version that created the index.
    /// </summary>
    public required int CreatedMajor { get; init; }

    /// <summary>
    /// The major version of the connected Elasticsearch server.
    /// </summary>
    public required int ServerMajor { get; init; }

    /// <summary>
    /// Whether the index must be reindexed before Elasticsearch is upgraded to the next major version, because an
    /// earlier major version than the connected server created it.
    /// </summary>
    /// <remarks>
    /// Compares versions only. Elasticsearch also accepts an index that was made read-only instead, but this stays
    /// <c>true</c> for it.
    /// </remarks>
    public bool RequiresReindex => CreatedMajor < ServerMajor;
}
