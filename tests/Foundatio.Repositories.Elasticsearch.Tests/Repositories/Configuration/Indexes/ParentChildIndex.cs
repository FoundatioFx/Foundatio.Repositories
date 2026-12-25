using Elastic.Clients.Elasticsearch.IndexManagement;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;

namespace Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;

public sealed class ParentChildIndex : VersionedIndex
{
    private readonly int _shards;

    public ParentChildIndex(IElasticConfiguration configuration, string name = "parentchild", int shards = 1) : base(configuration, name, 1)
    {
        _shards = shards;
    }

    public override void ConfigureIndex(CreateIndexRequestDescriptor idx)
    {
        base.ConfigureIndex(idx
            .Settings(s => s.NumberOfReplicas(0).NumberOfShards(_shards))
            .Mappings<IParentChildDocument>(m => m
                .Properties(p => p
                    .SetupDefaults()
                    .Join(d => d.Discriminator, j => j
                        .Relations(r => r.Add("parent", new[] { "child" }))
                    )
                )));
    }
}
