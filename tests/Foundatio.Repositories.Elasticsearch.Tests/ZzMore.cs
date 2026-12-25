#pragma warning disable
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ZzMore : ElasticRepositoryTestBase
{
    public ZzMore(ITestOutputHelper output) : base(output) { }
    public override async ValueTask InitializeAsync() { await base.InitializeAsync(); await RemoveDataAsync(); }
    void Out(string s) => TestContext.Current.TestOutputHelper!.WriteLine("ZZ " + s);

    sealed class ZzDailyIndex(IElasticConfiguration c, int version) : DailyIndex<LogEvent>(c, "daily-logevents", version, d => ((LogEvent)d).Date.UtcDateTime)
    {
        public override void ConfigureIndexMapping(TypeMappingDescriptor<LogEvent> map) => map.Dynamic(DynamicMapping.False).Properties(p => p.SetupDefaults().Keyword(e => e.CompanyId).Date(e => e.Date));
        public override void ConfigureIndex(CreateIndexRequestDescriptor idx) => base.ConfigureIndex(idx.Settings(s => s.NumberOfReplicas(0).NumberOfShards(1)));
    }

    [Theory]
    [InlineData("list-action", 0, true)]
    [InlineData("list-action", 0, false)]
    [InlineData("list-script", 0, true)]
    [InlineData("list-script", 0, false)]
    [InlineData("list-script", 3, true)]
    [InlineData("list-script", 3, false)]
    [InlineData("patch-script", 3, true)]
    [InlineData("patch-script", 3, false)]
    public async Task Daily(string op, int daysOff, bool discard)
    {
        var v1 = new ZzDailyIndex(_configuration, 1) { DiscardIndexesOnReindex = discard };
        var v2 = new ZzDailyIndex(_configuration, 2) { DiscardIndexesOnReindex = discard };
        await v1.DeleteAsync(); await v2.DeleteAsync(); await v1.ConfigureAsync();
        var repo = new DailyLogEventRepository(v1);
        var date = DateTimeOffset.UtcNow.AddDays(-daysOff);
        var logs = Enumerable.Range(0, 2).Select(_ => LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), message: "old", date: date)).ToList();
        await repo.AddAsync(logs, o => o.ImmediateConsistency());
        string alias = v1.GetIndex(logs[0]);
        var ids = new Ids(logs.Select(l => l.Id));
        await v2.ConfigureAsync();
        Task? write = null;
        await v2.ReindexAsync(async (p, _) =>
        {
            if (p is 91) { var o = LogEventGenerator.Generate(ObjectId.GenerateNewId().ToString(), message: "other", date: date); await _client.IndexAsync(o, i => i.Index(alias).Id(o.Id)); }
            else if (p is 96 && write is null)
            {
                write = Task.Run(async () =>
                {
                    if (op is "list-action") await repo.PatchAsync(ids, new ActionPatch<LogEvent>(l => l.Message = "new"));
                    else if (op is "list-script") await repo.PatchAsync(ids, new ScriptPatch("ctx._source.message = 'new';"));
                    else await repo.PatchAsync(ids[0], new ScriptPatch("ctx._source.message = 'new';"));
                });
                await Task.Delay(300, TestCancellationToken);
            }
        });
        Assert.NotNull(write);
        string outcome = "ok";
        try { await write; } catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message[..Math.Min(120, ex.Message.Length)]; }
        await _client.Indices.RefreshAsync("daily-logevents*");
        var stored = await _client.SearchAsync<LogEvent>(s => s.Indices(alias).Size(10));
        string messages = String.Join(",", stored.Hits.Where(h => ids.Any(i => i.Value == h.Id)).Select(h => h.Index.Split('-')[2] + ":" + h.Source!.Message));
        var m = await _client.Transport.RequestAsync<StringResponse>(HttpMethod.GET, "/daily-logevents*?filter_path=*.aliases,*.mappings.dynamic");
        Out($"daily {op,-12} idDateOff={daysOff} discard={discard,-5} alias=[{messages}] => {outcome} | indexes: {m.Body}");
        await _client.Transport.RequestAsync<StringResponse>(HttpMethod.DELETE, "/daily-logevents-v1-" + date.ToString("yyyy.MM.dd"));
        await v1.DeleteAsync(); await v2.DeleteAsync();
    }

    sealed class CacheDownRepo(MyAppElasticConfiguration c) : EmployeeRepository(c)
    {
        public bool Down;
        protected override Task InvalidateCacheAsync(IReadOnlyCollection<ModifiedDocument<Employee>> documents, ChangeType? changeType = null) => Down ? throw new InvalidOperationException("Cache is down") : base.InvalidateCacheAsync(documents, changeType);
    }

    [Fact]
    public async Task CacheDown()
    {
        var repo = new CacheDownRepo(_configuration);
        var log = new List<string>();
        repo.DocumentsAdded.AddSyncHandler((_, a) => log.Add("DocumentsAdded"));
        repo.DocumentsSaved.AddSyncHandler((_, a) => log.Add("DocumentsSaved"));
        repo.DocumentsRemoved.AddSyncHandler((_, a) => log.Add("DocumentsRemoved"));
        repo.DocumentsChanged.AddSyncHandler((_, a) => log.Add("DocumentsChanged"));
        repo.BeforePublishEntityChanged.AddSyncHandler((_, a) => log.Add("message"));
        async Task Try(string name, Func<Task> run)
        {
            log.Clear(); string outcome = "ok"; try { await run(); } catch (Exception ex) { outcome = ex.GetType().Name; }
            Out($"cache-down {name,-6} raised=[{String.Join(",", log)}] => {outcome}");
        }
        var e = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "a", age: 1);
        repo.Down = true;
        await Try("add", () => repo.AddAsync(e));
        e.Age = 2; await Try("save", () => repo.SaveAsync(e));
        await Try("remove", () => repo.RemoveAsync(e));
    }

    /// Run through cutproxy.py: half of the answer arrives, then the connection really drops.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RealCut(bool bulk)
    {
        string? flag = Environment.GetEnvironmentVariable("ZZ_FLAG"); if (flag is null) return;
        var repo = new EmployeeRepository(_configuration);
        var docs = Enumerable.Range(0, 2).Select(_ => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "a", age: 1)).ToList();
        await repo.AddAsync(docs, o => o.ImmediateConsistency().Cache());
        int events = 0; repo.DocumentsChanged.AddSyncHandler((_, a) => events += a.Documents.Count);
        var copies = docs.Select(d => { var c = EmployeeGenerator.Generate(d.Id, d.Name, age: 2); c.Version = d.Version; c.CreatedUtc = d.CreatedUtc; return c; }).ToList();
        File.WriteAllText(flag, "");
        string outcome = "ok";
        try { if (bulk) await repo.SaveAsync(copies); else await repo.SaveAsync(copies[0]); } catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message.Split('\n')[0]; }
        var stored = (await repo.GetByIdAsync(docs[0].Id, o => o.Cache(false)))!.Age;
        var cached = (await repo.GetByIdAsync(docs[0].Id, o => o.Cache()))!.Age;
        Out($"real-cut bulk={bulk} stored={stored} readThroughCache={cached} events={events} => {outcome}");
    }

    sealed class PlainRepo : ElasticRepositoryBase<Employee> { public PlainRepo(IIndex i, bool cache) : base(i) { if (!cache) DisableCache(); } }

    [Theory]
    [InlineData("script", false)]
    [InlineData("script", true)]
    [InlineData("partial", false)]
    [InlineData("partial", true)]
    [InlineData("action", true)]
    [InlineData("remove", false)]
    [InlineData("remove", true)]
    public async Task AllWhileBlocked(string op, bool cache)
    {
        var repo = new PlainRepo(_configuration.Employees, cache);
        var docs = Enumerable.Range(0, 2).Select(_ => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "a", age: 1)).ToList();
        await repo.AddAsync(docs, o => o.ImmediateConsistency());
        Assert.True((await _client.Indices.AddBlockAsync("employees", IndicesBlockOptions.Write)).IsValidResponse);
        string outcome; Log.Reset();
        try
        {
            long n = op switch
            {
                "script" => await repo.PatchAllAsync(q => q, new ScriptPatch("ctx._source.age = 2;")),
                "partial" => await repo.PatchAllAsync(q => q, new PartialPatch(new { age = 2 })),
                "action" => await repo.PatchAllAsync(q => q, new ActionPatch<Employee>(e => e.Age = 2)),
                _ => await repo.RemoveAllAsync(q => q)
            };
            outcome = "returned " + n;
        }
        catch (Exception ex) { outcome = ex.GetType().Name + ": " + ex.Message.Split('\n')[0]; }
        int errors = Log.LogEntries.Count(l => l.LogLevel >= Microsoft.Extensions.Logging.LogLevel.Error);
        Out($"all-while-blocked {op,-7} cache={cache,-5} errorsLogged={errors} => {outcome}");
    }

    [Fact]
    public async Task StaleSaveAfterReindex()
    {
        var v1 = new VersionedEmployeeIndex(_configuration, 1); var v2 = new VersionedEmployeeIndex(_configuration, 2);
        await _client.Indices.DeleteAsync("employees"); await v1.ConfigureAsync();
        var repo = new EmployeeRepository(v1);
        await repo.AddAsync(Enumerable.Range(0, 20).Select(i => EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "n" + i, age: 1)).ToList(), o => o.ImmediateConsistency());
        var last = await repo.AddAsync(EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString(), "last", age: 1), o => o.ImmediateConsistency());
        var x = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!; var y = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!;
        y.CompanyName = "written by Y"; await repo.SaveAsync(y, o => o.ImmediateConsistency());
        await v2.ConfigureAsync(); await v2.ReindexAsync((_, _) => Task.CompletedTask);
        x.Age = 2; string outcome = "ok"; try { await repo.SaveAsync(x); } catch (Exception ex) { outcome = ex.GetType().Name; }
        var stored = (await repo.GetByIdAsync(last.Id, o => o.Cache(false)))!;
        Out($"stale-save-after-reindex age={stored.Age} company={stored.CompanyName} => {outcome}");
        await v1.DeleteAsync(); await v2.DeleteAsync();
    }
}
