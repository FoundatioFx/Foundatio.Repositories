using System;
using System.Collections.Generic;
using System.Linq.Expressions;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Foundatio.Parsers.ElasticQueries;
using Foundatio.Repositories.Elasticsearch.CustomFields;
using Foundatio.Repositories.Elasticsearch.Queries.Builders;
using Foundatio.Repositories.Exceptions;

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

    /// <summary>
    /// Deletes the index from Elasticsearch, or the renamed copy that Elastic's Upgrade Assistant replaced it with. An index that does
    /// not exist is not an error. If the name is an alias of any other index, that index is kept and a warning is logged.
    /// </summary>
    /// <exception cref="RepositoryException">Elasticsearch failed, or the original name of a renamed copy is an alias of several indexes.</exception>
    Task DeleteAsync();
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
