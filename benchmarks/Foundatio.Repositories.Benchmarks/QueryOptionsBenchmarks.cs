using System.Linq;
using BenchmarkDotNet.Attributes;
using Foundatio.Repositories.Utility;

namespace Foundatio.Repositories.Benchmarks;

/// <summary>
/// Adds IDs to one query with one <c>Id(id)</c> call each, as a loop over documents does.
/// </summary>
[MemoryDiagnoser]
public class QueryOptionsBenchmarks
{
    private string[] _ids = [];

    [Params(100, 10_000)]
    public int Ids { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _ids = Enumerable.Range(0, Ids).Select(_ => ObjectId.GenerateNewId().ToString()).ToArray();
    }

    [Benchmark]
    public IRepositoryQuery SingleIdCalls()
    {
        var query = new RepositoryQuery();
        foreach (string id in _ids)
            query.Id(id);

        return query;
    }
}
