#pragma warning disable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Foundatio.Caching;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ZzNodes : ElasticRepositoryTestBase
{
    public ZzNodes(ITestOutputHelper output) : base(output) { }
    public override async ValueTask InitializeAsync() { await base.InitializeAsync(); await RemoveDataAsync(); }
    static Employee New(string n) => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), n, age: 1);
    void Out(string s) => TestContext.Current.TestOutputHelper!.WriteLine("ZZ " + s);
    async Task Block(string setting, object value) => Assert.True((await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT, "/employees/_settings", PostData.Serializable(new Dictionary<string, object> { [setting] = value }))).ApiCallDetails.HasSuccessfulStatusCode);

    sealed class PipelineRepo : EmployeeRepository { public PipelineRepo(MyAppElasticConfiguration c) : base(c) { DefaultPipeline = "zz"; } }

    /// The first node applies the write and its answer is lost. The second node refuses the client's own repeat.
    [Theory]
    [InlineData("patch-action", "block")]
    [InlineData("patch-action", "429")]
    [InlineData("list-action", "block")]
    [InlineData("list-action", "429")]
    [InlineData("list-script", "block")]
    [InlineData("add", "none")]
    [InlineData("add", "block")]
    [InlineData("add-bulk", "none")]
    [InlineData("save", "none")]
    [InlineData("save", "block")]
    [InlineData("remove", "block")]
    public async Task AppliedThenRefused(string op, string second)
    {
        using var conf = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log) { HasTwoNodes = true };
        var repo = new EmployeeRepository(conf);
        var docs = new List<Employee> { New("a"), New("b") };
        if (!op.StartsWith("add")) await repo.AddAsync(docs, o => o.ImmediateConsistency());
        int events = 0; repo.DocumentsChanged.AddSyncHandler((_, a) => events++);
        bool bulk = op is not ("add" or "save" or "remove");
        var method = op is "remove" ? HttpMethod.DELETE : bulk ? HttpMethod.POST : HttpMethod.PUT;
        string path = bulk ? "/_bulk" : "/_doc/";
        conf.Invoker.AfterLost = async () =>
        {
            if (second is "block") { await Block("index.blocks.write", true); _ = Task.Run(async () => { await Task.Delay(400); await Block("index.blocks.write", false); }); }
            else if (second is "429") conf.Invoker.Respond(method, path, 429, """{"error":{"type":"es_rejected_execution_exception","reason":"queue full"},"status":429}""");
        };
        conf.Invoker.LoseResponse(method, path, null);
        int before = conf.Invoker.CountRequests(method, path);
        string outcome = "ok";
        var ids = new Ids(docs.Select(d => d.Id));
        try
        {
            switch (op)
            {
                case "patch-action": await repo.PatchAsync(docs[0].Id, new ActionPatch<Employee>(e => e.Age++)); break;
                case "list-action": await repo.PatchAsync(ids, new ActionPatch<Employee>(e => e.Age++)); break;
                case "list-script": await repo.PatchAsync(ids, new ScriptPatch("ctx._source.age += 1;")); break;
                case "add": await repo.AddAsync(docs[0]); break;
                case "add-bulk": await repo.AddAsync(docs); break;
                case "save": docs[0].Age++; await repo.SaveAsync(docs[0]); break;
                case "remove": await repo.RemoveAsync(docs[0]); break;
            }
        }
        catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message[..Math.Min(220, ex.Message.Length)]; }
        await Task.Delay(500);
        var stored = (await repo.GetByIdAsync(docs[0].Id, o => o.Cache(false)))?.Age;
        Out($"nodes {op,-13} second={second,-6} requests={conf.Invoker.CountRequests(method, path) - before} storedAge={stored} events={events} => {outcome}");
    }

    /// Elasticsearch applies the write, but the response is cut off, so the client can't read it.
    [Theory]
    [InlineData("save")]
    [InlineData("save-bulk")]
    [InlineData("save-bulk-retry")]
    [InlineData("remove")]
    [InlineData("patch-action")]
    [InlineData("patch-script")]
    public async Task CutBody(string op)
    {
        using var conf = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var repo = new EmployeeRepository(conf);
        var docs = new List<Employee> { New("a"), New("b") };
        await repo.AddAsync(docs, o => o.ImmediateConsistency().Cache());
        var ids = new Ids(docs.Select(d => d.Id));
        await repo.GetByIdsAsync(ids, o => o.Cache());
        int events = 0; repo.DocumentsChanged.AddSyncHandler((_, a) => events += a.Documents.Count);
        bool bulk = op is not ("save" or "remove");
        var method = op is "remove" ? HttpMethod.DELETE : bulk ? HttpMethod.POST : HttpMethod.PUT;
        conf.Invoker.CutBody = "{\"took\":1,\"_index\":\"emplo";
        var copies = docs.Select(d => { var c = EmployeeGenerator.Generate(d.Id, d.Name, age: 2); c.Version = d.Version; c.CreatedUtc = d.CreatedUtc; return c; }).ToList();
        if (op is "save-bulk-retry")
        {
            // the first document is saved, the second is refused, and the response to its retry is cut off
            var r = await _client.IndexAsync(copies[0], i => i.Index("employees").Id(copies[0].Id));
            conf.Invoker.Respond(HttpMethod.POST, "/_bulk", 200, $$$$"""{"took":1,"errors":true,"items":[{"index":{"_index":"employees","_id":"{{{{copies[0].Id}}}}","_version":2,"result":"updated","_shards":{"total":1,"successful":1,"failed":0},"_seq_no":{{{{r.SeqNo}}}},"_primary_term":1,"status":200}},{"index":{"_index":"employees","_id":"{{{{copies[1].Id}}}}","status":429,"error":{"type":"es_rejected_execution_exception","reason":"queue full"}}}]}""");
            conf.Invoker.LoseResponse(HttpMethod.PUT, "/_doc/", null);
        }
        else conf.Invoker.LoseResponse(method, bulk ? "/_bulk" : "/_doc/", null);
        string outcome = "ok";
        try
        {
            switch (op)
            {
                case "save": await repo.SaveAsync(copies[0]); break;
                case "save-bulk": case "save-bulk-retry": await repo.SaveAsync(copies); break;
                case "remove": await repo.RemoveAsync(copies[0]); break;
                case "patch-action": await repo.PatchAsync(docs[0].Id, new ActionPatch<Employee>(e => e.Age = 2)); break;
                case "patch-script": await repo.PatchAsync(docs[0].Id, new ScriptPatch("ctx._source.age = 2;")); break;
            }
        }
        catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message.Split('\n')[0][..Math.Min(160, ex.Message.Split('\n')[0].Length)]; }
        async Task<string> Ages(bool cache) => String.Join(",", (await Task.WhenAll(docs.Select(d => repo.GetByIdAsync(d.Id, o => cache ? o.Cache() : o.Cache(false))))).Select(d => d?.Age.ToString() ?? "gone"));
        string stored = await Ages(false);
        Out($"cut {op,-16} stored={stored} readThroughCache={await Ages(true)} events={events} => {outcome}");
    }

    /// Which refusals of the real Elasticsearch are repeated.
    [Theory]
    [InlineData("index.blocks.write")]
    [InlineData("index.blocks.read_only")]
    [InlineData("index.blocks.metadata")]
    [InlineData("index.blocks.read_only_allow_delete")]
    [InlineData("cluster.blocks.read_only")]
    public async Task Refusals(string block)
    {
        using var conf = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var repo = new EmployeeRepository(conf);
        var docs = new List<Employee> { New("a"), New("b") };
        await repo.AddAsync(docs, o => o.ImmediateConsistency());
        async Task Set(object v)
        {
            if (block.StartsWith("cluster")) { var c = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.PUT, "/_cluster/settings", PostData.String($"{{\"persistent\":{{\"{block}\":{(v is true ? "true" : "null")}}}}}")); Assert.True(c.ApiCallDetails.HasSuccessfulStatusCode, c.Body); }
            else await Block(block, v);
        }
        await Set(true);
        try
        {
            var ids = new Ids(docs.Select(d => d.Id));
            foreach (var (name, run) in new (string, Func<Task>)[] {
                ("add", () => repo.AddAsync(New("c"), o => o.Retry(2))), ("save", () => repo.SaveAsync(docs[0], o => o.Retry(2))), ("save-bulk", () => repo.SaveAsync(docs, o => o.Retry(2))),
                ("patch-action", () => repo.PatchAsync(docs[0].Id, new ActionPatch<Employee>(e => e.Age++), o => o.Retry(2))), ("patch-script", () => repo.PatchAsync(docs[0].Id, new ScriptPatch("ctx._source.age += 1;"), o => o.Retry(2))),
                ("list-script", () => repo.PatchAsync(ids, new ScriptPatch("ctx._source.age += 1;"), o => o.Retry(2))), ("remove", () => repo.RemoveAsync(docs[0], o => o.Retry(2))) })
            {
                int n() => conf.Invoker.CountRequests(HttpMethod.PUT, "/_doc/") + conf.Invoker.CountRequests(HttpMethod.POST, "/_bulk") + conf.Invoker.CountRequests(HttpMethod.DELETE, "/_doc/");
                int before = n(); string outcome = "ok";
                try { await run(); } catch (Exception ex) { int i = ex.Message.IndexOf("["); outcome = ex.GetType().Name + ": " + ex.Message[Math.Max(0, i)..][..Math.Min(170, ex.Message.Length - Math.Max(0, i))]; }
                Out($"refusal {block,-36} {name,-13} requests={n() - before} => {outcome}");
            }
        }
        finally { await Set(false); }
    }
}
