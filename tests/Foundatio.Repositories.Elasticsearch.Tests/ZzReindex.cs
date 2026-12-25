#pragma warning disable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using System.Text.Json.Nodes;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ZzReindex : ElasticRepositoryTestBase
{
    public ZzReindex(ITestOutputHelper output) : base(output) { }
    public override async ValueTask InitializeAsync() { await base.InitializeAsync(); await RemoveDataAsync(false); }

    public static IEnumerable<object[]> Cases()
    {
        foreach (string op in new[] { "add", "save", "save-skip", "save-bulk", "remove", "patch-action", "patch-script", "list-action", "list-json", "list-script", "list-partial", "patchall-action", "patchall-script", "removeall" })
            foreach (bool discard in new[] { true, false })
                yield return [op, discard];
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Refused(string op, bool discard)
    {
        var v1 = new VersionedEmployeeIndex(_configuration, 1) { DiscardIndexesOnReindex = discard };
        var v2 = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = discard };
        await v1.DeleteAsync(); await v2.DeleteAsync();
        await v1.ConfigureAsync();
        var repo = new EmployeeRepository(v1);
        int saved = 0, messages = 0;
        repo.DocumentsChanged.AddSyncHandler((_, a) => saved++);
        repo.BeforePublishEntityChanged.AddSyncHandler((_, a) => messages++);
        var docs = Enumerable.Range(0, 3).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "n" + i, age: 1)).ToList();
        await repo.AddAsync(docs, o => o.ImmediateConsistency());
        // change the first so that the order of the sequence numbers differs in the new index
        docs[0].Name = "changed"; await repo.SaveAsync(docs[0], o => o.ImmediateConsistency());
        await v2.ConfigureAsync();
        saved = messages = 0;
        var two = docs.Take(2).ToList();
        var ids = new Ids(two.Select(d => d.Id));
        var added = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "added", age: 2);
        Task? write = null;
        async Task WriteAsync()
        {
            switch (op)
            {
                case "add": await repo.AddAsync(added); break;
                case "save": two[0].Age = 2; await repo.SaveAsync(two[0]); break;
                case "save-skip": two[0].Age = 2; await repo.SaveAsync(two[0], o => o.SkipVersionCheck()); break;
                case "save-bulk": two[0].Age = two[1].Age = 2; await repo.SaveAsync(two); break;
                case "remove": await repo.RemoveAsync(two[0]); break;
                case "patch-action": await repo.PatchAsync(two[0].Id, new ActionPatch<Employee>(e => e.Age = 2)); break;
                case "patch-script": await repo.PatchAsync(two[0].Id, new ScriptPatch("ctx._source.age = 2;")); break;
                case "list-action": await repo.PatchAsync(ids, new ActionPatch<Employee>(e => e.Age = 2)); break;
                case "list-json": await repo.PatchAsync(ids, new JsonPatch(new PatchDocument(new ReplaceOperation { Path = "age", Value = JsonValue.Create(2) }))); break;
                case "list-script": await repo.PatchAsync(ids, new ScriptPatch("ctx._source.age = 2;")); break;
                case "list-partial": await repo.PatchAsync(ids, new PartialPatch(new { age = 2 })); break;
                case "patchall-action": await repo.PatchAllAsync(q => q.Id(ids), new ActionPatch<Employee>(e => e.Age = 2)); break;
                case "patchall-script": await repo.PatchAllAsync(q => q.Id(ids), new ScriptPatch("ctx._source.age = 2;")); break;
                case "removeall": await repo.RemoveAllAsync(q => q.Id(ids)); break;
            }
        }
        var other = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "other", age: 1);
        await v2.ReindexAsync(async (p, _) =>
        {
            if (p is 91) { await _client.IndexAsync(other, i => i.Index("employees").Id(other.Id)); }
            else if (p is 96 && write is null) { write = Task.Run(WriteAsync); await Task.Delay(300, TestCancellationToken); }
        });
        Assert.NotNull(write);
        bool wasPending = !write.IsCompleted;
        string outcome = "ok";
        var sw = System.Diagnostics.Stopwatch.StartNew();
        try { await write; } catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message[..Math.Min(300, ex.Message.Length)]; }
        await _client.Indices.RefreshAsync("employees*");
        async Task<string> Show(string index)
        {
            if (!(await _client.Indices.ExistsAsync(index)).Exists) return "-";
            var r = await _client.SearchAsync<Employee>(s => s.Indices(index).Size(10));
            return String.Join(" ", r.Documents.Where(d => d.Id == added.Id || ids.Any(i => i.Value == d.Id)).OrderBy(d => d.Id, StringComparer.Ordinal).Select(d => (d.Id == added.Id ? "added" : d.Id == two[0].Id ? "A" : "B") + "=" + d.Age));
        }
        TestContext.Current.TestOutputHelper!.WriteLine($"ZZ {op,-15} discard={discard,-5} pendingAfterReindex={wasPending} waited={sw.ElapsedMilliseconds}ms events={saved} messages={messages} v1(old)=[{await Show("employees-v1")}] alias=[{await Show("employees")}] => {outcome}");
    }

    /// X reads the last added document, Y saves it, a reindex runs, and the save of X is refused by the block.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LostUpdate(bool withReindex)
    {
        var v1 = new VersionedEmployeeIndex(_configuration, 1);
        var v2 = new VersionedEmployeeIndex(_configuration, 2);
        await v1.DeleteAsync(); await v2.DeleteAsync(); await v1.ConfigureAsync();
        var repo = new EmployeeRepository(v1);
        await repo.AddAsync(Enumerable.Range(0, 20).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "n" + i, age: 1)).ToList(), o => o.ImmediateConsistency());
        var last = await repo.AddAsync(EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "last", age: 1), o => o.ImmediateConsistency());
        var x = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!;
        var y = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!;
        y.CompanyName = "written by Y"; await repo.SaveAsync(y, o => o.ImmediateConsistency());
        x.Age = 2;
        Task? write = null; string outcome = "ok";
        if (withReindex)
        {
            await v2.ConfigureAsync();
            var other = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "other", age: 1);
            await v2.ReindexAsync(async (p, _) =>
            {
                if (p is 91) await _client.IndexAsync(other, i => i.Index("employees").Id(other.Id));
                else if (p is 96 && write is null) { write = Task.Run(() => repo.SaveAsync(x)); await Task.Delay(300, TestCancellationToken); }
            });
        }
        else write = repo.SaveAsync(x);
        try { await write!; } catch (Exception ex) { outcome = ex.GetType().Name; }
        var stored = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!;
        TestContext.Current.TestOutputHelper!.WriteLine($"ZZ lost-update reindex={withReindex} age={stored.Age} company={stored.CompanyName} => {outcome}");
    }

    /// The patch has read its documents from the old index when the whole reindex happens, and writes afterwards.
    [Theory]
    [InlineData("patchall", true)]
    [InlineData("patchall", false)]
    [InlineData("list", true)]
    [InlineData("list", false)]
    [InlineData("single", true)]
    [InlineData("single", false)]
    public async Task ReadBeforeWriteAfter(string op, bool discard)
    {
        var v1 = new VersionedEmployeeIndex(_configuration, 1) { DiscardIndexesOnReindex = discard };
        var v2 = new VersionedEmployeeIndex(_configuration, 2) { DiscardIndexesOnReindex = discard };
        await v1.DeleteAsync(); await v2.DeleteAsync(); await v1.ConfigureAsync();
        var repo = new EmployeeRepository(v1);
        var docs = Enumerable.Range(0, 2).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "n" + i, age: 1)).ToList();
        await repo.AddAsync(docs, o => o.ImmediateConsistency()); await v2.ConfigureAsync();
        bool done = false;
        var patch = new ActionPatch<Employee>(e => { if (!done) { done = true; v2.ReindexAsync((_, _) => Task.CompletedTask).GetAwaiter().GetResult(); } e.Age = 2; });
        var ids = new Ids(docs.Select(d => d.Id)); string outcome = "ok";
        try
        {
            if (op is "patchall") outcome = "returned " + await repo.PatchAllAsync(q => q.Id(ids), patch);
            else if (op is "list") outcome = "returned " + await repo.PatchAsync(ids, patch);
            else outcome = "returned " + await repo.PatchAsync(docs[0].Id, patch);
        }
        catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message[..Math.Min(160, ex.Message.Length)]; }
        await _client.Indices.RefreshAsync("employees*");
        async Task<string> Ages(string index) => (await _client.Indices.ExistsAsync(index)).Exists ? String.Join(",", (await _client.SearchAsync<Employee>(s => s.Indices(index).Size(10))).Documents.Select(d => d.Age)) : "-";
        TestContext.Current.TestOutputHelper!.WriteLine($"ZZ read-before-write-after {op,-8} discard={discard,-5} v1(old)=[{await Ages("employees-v1")}] alias=[{await Ages("employees")}] => {outcome}");
    }
}
