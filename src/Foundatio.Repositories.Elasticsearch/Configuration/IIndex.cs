using System;
using System.Collections.Generic;
using System.Linq.Expressions;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

public interface IIndex : IDisposable
{
    string Name { get; }
    bool HasMultipleIndexes { get; }
    IElasticQueryBuilder QueryBuilder { get; }
    ElasticMappingResolver MappingResolver { get; }
    ElasticQueryParser QueryParser { get; }
    IElasticConfiguration Configuration { get; }
    IDictionary<string, ICustomFieldType> CustomFieldTypes { get; }

    void ConfigureSettings(ElasticsearchClientSettings settings);
    Task ConfigureAsync();
    Task EnsureIndexAsync(object? target);
    Task MaintainAsync(bool includeOptionalTasks = true);
    Task DeleteAsync();

    /// <summary>
    /// Copies the documents of an older version of this index to the current version and moves the aliases. Does nothing if the
    /// index is up to date.
    /// </summary>
    /// <param name="progressCallbackAsync">Called with the progress in percent and a message. An exception stops the reindex.</param>
    /// <remarks>
    /// Elasticsearch refuses writes to the index with the status 403 while the last changes are copied and the aliases move.
    /// An index of an older version that is kept still refuses writes afterwards.
    /// </remarks>
    /// <exception cref="ReindexIncompleteException">
    /// A complete copy wasn't confirmed, so the aliases still point to the older version unless the message says otherwise. Always
    /// thrown for an index without versions, because it can't be copied to itself.
    /// </exception>
    /// <exception cref="AggregateException">
    /// Some partitions of a daily or monthly index couldn't be reindexed, the others were. It contains the exception of each partition.
    /// </exception>
    Task ReindexAsync(Func<int, string?, Task>? progressCallbackAsync = null);

    string CreateDocumentId(object document);
    string[] GetIndexesByQuery(IRepositoryQuery query);
    string GetIndex(object target);
}

public interface IIndex<T> : IIndex where T : class
{
    void ConfigureIndexMapping(TypeMappingDescriptor<T> map);
    Inferrer Infer { get; }
    string InferField(Expression<Func<T, object?>> objectPath);
    string InferPropertyName(Expression<Func<T, object?>> objectPath);
}
