using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;

namespace Foundatio.Repositories.Elasticsearch.Tests.Repositories;

public interface IParentRepository : ISearchableRepository<Parent> { }

public class ParentRepository : ElasticRepositoryBase<Parent>, IParentRepository
{
    public ParentRepository(MyAppElasticConfiguration elasticConfiguration) : this(elasticConfiguration.ParentChild) { }

    public ParentRepository(IIndex index) : base(index)
    {
        BeforeQuery.AddHandler(OnBeforeQuery);
        DocumentsChanging.AddHandler(OnDocumentsChanging);
    }

    private Task OnDocumentsChanging(object sender, DocumentsChangeEventArgs<Parent> args)
    {
        foreach (var doc in args.Documents.Select(d => d.Value))
            doc.Discriminator = JoinField.Root<Parent>();

        return Task.CompletedTask;
    }

    private Task OnBeforeQuery(object sender, BeforeQueryEventArgs<Parent> args)
    {
        args.Query.Discriminator("parent");
        return Task.CompletedTask;
    }
}
