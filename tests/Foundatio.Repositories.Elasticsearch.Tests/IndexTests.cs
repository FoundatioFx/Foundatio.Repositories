using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Exceptionless.DateTimeExtensions;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration.Indexes;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Utility;
using Foundatio.Utility;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using LogLevel = Microsoft.Extensions.Logging.LogLevel;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class IndexTests : ElasticRepositoryTestBase
{
    // Each in-place upgrade test uses a distinct version so its "employees-vN" index name is unique and
    // cannot collide with the other upgrade tests or with the v1/v2 indexes used elsewhere in this class.
    private const int AddAnalyzerWarningVersion = 5;
    private const int UpgradeInPlaceVersion = 6;
    private const int NewAnalyzerUsableVersion = 7;

    public IndexTests(ITestOutputHelper output) : base(output)
    {
        Log.SetLogLevel<EmployeeRepository>(LogLevel.Trace);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync(false);
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task CanCreateDailyAliasesAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));
        var index = new DailyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository repository = new EmployeeRepository(index);

        for (int i = 0; i < 35; i += 5)
        {
            var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractDays(i)));
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            Assert.Equal(1, await index.GetCurrentVersionAsync());
            var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(existsResponse);
            Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
            Assert.True(existsResponse.Exists);

            var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(aliasesResponse);
            Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
            Assert.NotNull(aliasesResponse.Aliases);
            var indices = aliasesResponse.Aliases;
#else
            Assert.NotNull(aliasesResponse.Values);
            var indices = aliasesResponse.Values;
#endif
            Assert.Single(indices);

            var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
            aliases.Sort();

            Assert.Equal(GetExpectedEmployeeDailyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));
        }
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task CanCreateMonthlyAliasesAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));
        var index = new MonthlyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository repository = new EmployeeRepository(index);

        for (int i = 0; i < 4; i++)
        {
            var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractMonths(i)));
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            Assert.Equal(1, await index.GetCurrentVersionAsync());
            var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(existsResponse);
            Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
            Assert.True(existsResponse.Exists);

            var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(aliasesResponse);
            Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
            Assert.NotNull(aliasesResponse.Aliases);
            var indices = aliasesResponse.Aliases;
#else
            Assert.NotNull(aliasesResponse.Values);
            var indices = aliasesResponse.Values;
#endif
            Assert.Single(indices);

            var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
            aliases.Sort();

            Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));
        }
    }

    public static IEnumerable<object[]> AliasesDatesToCheck => new List<object[]> {
        new object[] { new DateTime(2016, 2, 29, 0, 0, 0, DateTimeKind.Utc) },
        new object[] { new DateTime(2016, 8, 31, 0, 0, 0, DateTimeKind.Utc) },
        new object[] { new DateTime(2016, 9, 1, 0, 0, 0, DateTimeKind.Utc) },
        new object[] { new DateTime(2017, 3, 1, 0, 0, 0, DateTimeKind.Utc) },
        new object[] { new DateTime(2017, 4, 10, 18, 43, 39, 0, DateTimeKind.Utc) },
        new object[] { new DateTime(2017, 12, 31, 11, 59, 59, DateTimeKind.Utc).EndOfDay() },
        new object[] { DateTime.UtcNow }
    }.ToArray();

    [Fact]
    public async Task GetByDateBasedIndexAsync()
    {
        await _configuration.DailyLogEvents.ConfigureAsync();

        var indexes = await _client.GetIndicesPointingToAliasAsync(_configuration.DailyLogEvents.Name);
        Assert.Empty(indexes);

        var alias = await _client.Indices.GetAliasAsync((Indices)_configuration.DailyLogEvents.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(alias);
        Assert.False(alias.IsValidResponse);

        var utcNow = DateTime.UtcNow;
        ILogEventRepository repository = new DailyLogEventRepository(_configuration);
        var logEvent = await repository.AddAsync(LogEventGenerator.Generate(createdUtc: utcNow));
        Assert.NotNull(logEvent);
        Assert.NotNull(logEvent.Id);

        logEvent = await repository.AddAsync(LogEventGenerator.Generate(createdUtc: utcNow.SubtractDays(1)), o => o.ImmediateConsistency());
        Assert.NotNull(logEvent);
        Assert.NotNull(logEvent.Id);

        alias = await _client.Indices.GetAliasAsync((Indices)_configuration.DailyLogEvents.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(alias);
        Assert.True(alias.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(alias.Aliases);
        var aliasIndices = alias.Aliases;
#else
        Assert.NotNull(alias.Values);
        var aliasIndices = alias.Values;
#endif
        Assert.Equal(2, aliasIndices.Count);

        indexes = await _client.GetIndicesPointingToAliasAsync(_configuration.DailyLogEvents.Name);
        Assert.Equal(2, indexes.Count);

        await repository.RemoveAllAsync(o => o.ImmediateConsistency());

        Assert.Equal(0, await repository.CountAsync());
    }

    [Fact]
    public async Task MaintainWillCreateAliasOnVersionedIndexAsync()
    {
        var version1Index = new VersionedEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new VersionedEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        // Indexes don't exist yet so the current version will be the index version.
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version1Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        Assert.True((await _client.Indices.ExistsAsync(version2Index.VersionedName, cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        // delete all aliases
        await _configuration.Cache.RemoveAllAsync();
        await DeleteAliasesAsync(version1Index.VersionedName);
        await DeleteAliasesAsync(version2Index.VersionedName);

        await _client.Indices.RefreshAsync(Elastic.Clients.Elasticsearch.Indices.All, cancellationToken: TestCancellationToken);
        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)$"{version1Index.VersionedName},{version2Index.VersionedName}", cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        Assert.Empty(indices.Values.SelectMany(i => i.Aliases));

        // Indexes exist but no alias so the oldest index version will be used.
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        await version1Index.MaintainAsync();
        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.VersionedName, cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices.Single().Value.Aliases);
        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.VersionedName, cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Empty(indices.Single().Value.Aliases);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task MaintainWillCreateAliasesOnTimeSeriesIndexAsync()
    {
        var utcNow = DateTimeOffset.UtcNow;
        _configuration.TimeProvider = new FakeTimeProvider(utcNow);
        var version1Index = new DailyEmployeeIndex(_configuration, 1);
        await version1Index.DeleteAsync();

        var version2Index = new DailyEmployeeIndex(_configuration, 2);
        await version2Index.DeleteAsync();

        // Indexes don't exist yet so the current version will be the index version.
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        await using AsyncDisposableAction _ = new(() => version1Index.DeleteAsync());
        await version1Index.ConfigureAsync();
        await version1Index.EnsureIndexAsync(utcNow.UtcDateTime);
        Assert.True((await _client.Indices.ExistsAsync(version1Index.GetVersionedIndex(utcNow.UtcDateTime), cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());

        // delete all aliases
        await _configuration.Cache.RemoveAllAsync();
        await DeleteAliasesAsync(version1Index.GetVersionedIndex(utcNow.UtcDateTime));

        await using AsyncDisposableAction version2Scope = new(() => version2Index.DeleteAsync());
        await version2Index.ConfigureAsync();
        await version2Index.EnsureIndexAsync(utcNow.UtcDateTime);
        Assert.True((await _client.Indices.ExistsAsync(version2Index.GetVersionedIndex(utcNow.UtcDateTime), cancellationToken: TestCancellationToken)).Exists);
        Assert.Equal(2, await version2Index.GetCurrentVersionAsync());

        // delete all aliases
        await _configuration.Cache.RemoveAllAsync();
        await DeleteAliasesAsync(version2Index.GetVersionedIndex(utcNow.UtcDateTime));

        await _client.Indices.RefreshAsync(Elastic.Clients.Elasticsearch.Indices.All, cancellationToken: TestCancellationToken);
        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)$"{version1Index.GetVersionedIndex(utcNow.UtcDateTime)},{version2Index.GetVersionedIndex(utcNow.UtcDateTime)}", cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        Assert.Empty(indices.Values.SelectMany(i => i.Aliases));

        // Indexes exist but no alias so the oldest index version will be used.
        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());

        await version1Index.MaintainAsync();
        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version1Index.GetVersionedIndex(utcNow.UtcDateTime), cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Equal(version1Index.Aliases.Count + 1, indices.Single().Value.Aliases.Count);
        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)version2Index.GetVersionedIndex(utcNow.UtcDateTime), cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Empty(indices.Single().Value.Aliases);

        Assert.Equal(1, await version1Index.GetCurrentVersionAsync());
        Assert.Equal(1, await version2Index.GetCurrentVersionAsync());
    }

    private async Task DeleteAliasesAsync(string index)
    {
        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index, cancellationToken: TestCancellationToken);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        var aliases = indices.Single(a => a.Key == index).Value.Aliases.Select(s => s.Key).ToList();
        foreach (string alias in aliases)
        {
            await _client.Indices.DeleteAliasAsync(new Elastic.Clients.Elasticsearch.IndexManagement.DeleteAliasRequest(index, alias), cancellationToken: TestCancellationToken);
        }
    }

    [Fact]
    public async Task MaintainDailyIndexesAsync()
    {
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow.Subtract(TimeSpan.FromDays(15)));
        _configuration.TimeProvider = timeProvider;
        var index = new DailyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository repository = new EmployeeRepository(index);

        var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: timeProvider.GetUtcNow().UtcDateTime), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        await index.MaintainAsync();
        Assert.Equal(1, await index.GetCurrentVersionAsync());
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(index, timeProvider.GetUtcNow().UtcDateTime, employee.CreatedUtc), String.Join(", ", aliases));

        timeProvider.Advance(TimeSpan.FromDays(6));
        index.MaxIndexAge = TimeSpan.FromDays(10);
        await index.MaintainAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(index, timeProvider.GetUtcNow().UtcDateTime, employee.CreatedUtc), String.Join(", ", aliases));

        timeProvider.Advance(TimeSpan.FromDays(9));
        await index.MaintainAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.False(aliasesResponse.IsValidResponse);
    }

    [Fact]
    public async Task MaintainMonthlyIndexesAsync()
    {
        var utcNow = new DateTimeOffset(2016, 8, 31, 0, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(utcNow);
        _configuration.TimeProvider = timeProvider;
        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = timeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - timeProvider.GetUtcNow().UtcDateTime.SubtractMonths(4).StartOfMonth()
        };
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository repository = new EmployeeRepository(index);

        for (int i = 0; i < 4; i++)
        {
            var created = utcNow.SubtractMonths(i);
            var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: created.UtcDateTime));
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            Assert.Equal(1, await index.GetCurrentVersionAsync());
            var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(existsResponse);
            Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
            Assert.True(existsResponse.Exists);

            var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(aliasesResponse);
            Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
            Assert.NotNull(aliasesResponse.Aliases);
            var indices = aliasesResponse.Aliases;
#else
            Assert.NotNull(aliasesResponse.Values);
            var indices = aliasesResponse.Values;
#endif
            Assert.Single(indices);

            var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
            aliases.Sort();

            Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow.UtcDateTime, employee.CreatedUtc), String.Join(", ", aliases));
        }

        await index.MaintainAsync();

        for (int i = 0; i < 4; i++)
        {
            var created = utcNow.SubtractMonths(i);
            var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: created.UtcDateTime));
            Assert.NotNull(employee);
            Assert.NotNull(employee.Id);

            Assert.Equal(1, await index.GetCurrentVersionAsync());
            var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(existsResponse);
            Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
            Assert.True(existsResponse.Exists);

            var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
            _logger.LogRequest(aliasesResponse);
            Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
            Assert.NotNull(aliasesResponse.Aliases);
            var indices = aliasesResponse.Aliases;
#else
            Assert.NotNull(aliasesResponse.Values);
            var indices = aliasesResponse.Values;
#endif
            Assert.Single(indices);

            var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
            aliases.Sort();

            Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow.UtcDateTime, employee.CreatedUtc), String.Join(", ", aliases));
        }
    }

    [Fact]
    public async Task MaintainOnlyOldIndexesAsync()
    {
        _configuration.TimeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow.EndOfYear());

        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12).StartOfMonth()
        };

        await index.EnsureIndexAsync(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12));
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        index.MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.StartOfMonth();

        await index.MaintainAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Fact]
    public async Task CanCreateAndDeleteIndex()
    {
        var index = new EmployeeIndex(_configuration);

        await index.ConfigureAsync();
        var existsResponse = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await index.DeleteAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Fact]
    public async Task CanChangeIndexSettings()
    {
        var index1 = new VersionedEmployeeIndex(_configuration, 1, i => i
            .Settings(s => s
                .NumberOfReplicas(0)
                .AddOtherSetting("index.mapping.total_fields.limit", 2000)
                .Analysis(a => a.Analyzers(a1 => a1.Custom("custom1", c => c.Filter("uppercase").Tokenizer("whitespace"))))
            ));
        await index1.DeleteAsync();

        await index1.ConfigureAsync();
        var settings = await _client.Indices.GetSettingsAsync((Indices)index1.VersionedName, cancellationToken: TestCancellationToken);
        Assert.NotNull(settings.Settings);
        var indexSettingsEntry = settings.Settings[index1.VersionedName];
        Assert.NotNull(indexSettingsEntry.Settings);
        var indexSettings = indexSettingsEntry.Settings;
        var replicas = indexSettings.Index?.NumberOfReplicas ?? indexSettings.NumberOfReplicas;
        Assert.NotNull(replicas);
        var replicaCount = replicas.Match(i => i, s => int.Parse(s!));
        Assert.Equal(0, replicaCount);
        Assert.NotNull(indexSettings.Index);
        var indexSection = indexSettings.Index;
        Assert.NotNull(indexSection.Analysis);
        Assert.NotNull(indexSection.Analysis.Analyzers);
        Assert.NotNull(indexSection.Analysis.Analyzers["custom1"]);

        var index2 = new VersionedEmployeeIndex(_configuration, 1, i => i.Settings(s => s
            .NumberOfReplicas(1)
            .AddOtherSetting("index.mapping.total_fields.limit", 3000)
            .Analysis(a => a.Analyzers(a1 => a1.Custom("custom1", c => c.Filter("uppercase").Tokenizer("whitespace")).Custom("custom2", c => c.Filter("uppercase").Tokenizer("whitespace"))))
        ));

        await index2.ConfigureAsync();
        settings = await _client.Indices.GetSettingsAsync((Indices)index1.VersionedName, cancellationToken: TestCancellationToken);
        Assert.NotNull(settings.Settings);
        indexSettingsEntry = settings.Settings[index1.VersionedName];
        Assert.NotNull(indexSettingsEntry.Settings);
        indexSettings = indexSettingsEntry.Settings;
        replicas = indexSettings.Index?.NumberOfReplicas ?? indexSettings.NumberOfReplicas;
        Assert.NotNull(replicas);
        replicaCount = replicas.Match(i => i, s => int.Parse(s!));
        Assert.Equal(1, replicaCount);
        Assert.NotNull(indexSettings.Index);
        indexSection = indexSettings.Index;
        Assert.NotNull(indexSection.Analysis);
        Assert.NotNull(indexSection.Analysis.Analyzers);
        Assert.NotNull(indexSection.Analysis.Analyzers["custom1"]);
        Assert.NotNull(indexSection.Analysis.Analyzers["custom2"]);
    }

    [Fact]
    public async Task CanAddIndexMappings()
    {
        var index1 = new VersionedEmployeeIndex(_configuration, 1, null, m => m.Properties(p => p.Keyword(e => e.EmailAddress)));
        await index1.DeleteAsync();

        await index1.ConfigureAsync();
        var fieldMapping = await _client.Indices.GetFieldMappingAsync<Employee>(new Field("emailAddress"), d => d.Indices(index1.VersionedName), cancellationToken: TestCancellationToken);
        Assert.True(fieldMapping.IsValidResponse);
        Assert.True(fieldMapping.FieldMappings.TryGetValue(index1.VersionedName, out var indexMapping));
        Assert.True(indexMapping.Mappings.ContainsKey("emailAddress"));

        var index2 = new VersionedEmployeeIndex(_configuration, 1, null, m => m.Properties(p => p.Keyword(e => e.EmailAddress).IntegerNumber(e => e.Age)));

        await index2.ConfigureAsync();
        fieldMapping = await _client.Indices.GetFieldMappingAsync<Employee>(new Field("age"), d => d.Indices(index2.VersionedName), cancellationToken: TestCancellationToken);
        Assert.True(fieldMapping.IsValidResponse);
        Assert.True(fieldMapping.FieldMappings.TryGetValue(index2.VersionedName, out indexMapping));
        Assert.True(indexMapping.Mappings.ContainsKey("age"));
    }

    [Fact]
    public async Task WillWarnWhenAttemptingToChangeFieldMappingType()
    {
        var index1 = new VersionedEmployeeIndex(_configuration, 1, null, m => m.Properties(p => p.Keyword(e => e.EmailAddress)));
        await index1.DeleteAsync();

        await index1.ConfigureAsync();
        var existsResponse = await _client.Indices.ExistsAsync(index1.VersionedName, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var index2 = new VersionedEmployeeIndex(_configuration, 1, null, m => m.Properties(p => p.IntegerNumber(e => e.EmailAddress)));

        await index2.ConfigureAsync();
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Error && l.Message.Contains("requires a new index version"));
    }

    [Fact]
    public async Task ConfigureAsync_WhenAddingNewAnalyzerToExistingIndex_LogsCloseReopenWarning()
    {
        // Arrange
        var index = new UpgradeableEmployeeIndex(_configuration, AddAnalyzerWarningVersion);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        Log.Reset();

        // Act
        var upgradedIndex = new UpgradedEmployeeIndex(_configuration, AddAnalyzerWarningVersion);
        await upgradedIndex.ConfigureAsync();

        // Assert
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains("Adding new analyzer") && l.Message.Contains("custom2"));
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains("Adding new tokenizer") && l.Message.Contains("comma_whitespace"));
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains("Adding new analyzer") && l.Message.Contains("custom1"));
    }

    [Fact]
    public async Task ConfigureAsync_WhenUpgradingInPlaceMultipleTimes_RetainsAllAnalyzersAndMappings()
    {
        // Arrange
        var index = new UpgradeableEmployeeIndex(_configuration, UpgradeInPlaceVersion);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();

        // Act
        var upgradedIndex = new UpgradedEmployeeIndex(_configuration, UpgradeInPlaceVersion);
        await upgradedIndex.ConfigureAsync();
        await index.ConfigureAsync();

        // Assert
        var settings = await _client.Indices.GetSettingsAsync((Indices)index.VersionedName, cancellationToken: TestCancellationToken);
        Assert.NotNull(settings.Settings);
        var analyzers = settings.Settings[index.VersionedName].Settings?.Index?.Analysis?.Analyzers;
        Assert.NotNull(analyzers);
        Assert.Contains("custom1", analyzers.Select(a => a.Key));
        Assert.Contains("custom2", analyzers.Select(a => a.Key));

        var fieldMapping = await _client.Indices.GetFieldMappingAsync<Employee>(new Field("upgradedField"), d => d.Indices(index.VersionedName), cancellationToken: TestCancellationToken);
        Assert.True(fieldMapping.IsValidResponse);
        Assert.True(fieldMapping.FieldMappings.TryGetValue(index.VersionedName, out var indexMapping));
        Assert.True(indexMapping.Mappings.ContainsKey("upgradedField"));
    }

    [Fact]
    public async Task ConfigureAsync_AfterAddingAnalyzerToExistingIndex_NewAnalyzerIsUsable()
    {
        // Arrange
        var index = new UpgradeableEmployeeIndex(_configuration, NewAnalyzerUsableVersion);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();

        // Act
        var upgradedIndex = new UpgradedEmployeeIndex(_configuration, NewAnalyzerUsableVersion);
        await upgradedIndex.ConfigureAsync();

        // Assert
        var settings = await _client.Indices.GetSettingsAsync((Indices)index.VersionedName, cancellationToken: TestCancellationToken);
        Assert.NotNull(settings.Settings[index.VersionedName].Settings?.Index?.Analysis?.Analyzers?["custom2"]);

        // The new analyzer is applied via PutSettings(.Reopen()); refresh first, then allow a brief window for it to propagate to all shards.
        await _client.Indices.RefreshAsync((Indices)index.VersionedName, cancellationToken: TestCancellationToken);
        AnalyzeIndexResponse? analyzeResponse = null;
        for (int attempt = 0; attempt < 5; attempt++)
        {
            analyzeResponse = await _client.Indices.AnalyzeAsync((IndexName)index.VersionedName, a => a
                .Analyzer("custom2")
                .Text("Foo,Bar Baz"), TestCancellationToken);
            if (analyzeResponse.IsValidResponse)
                break;

            await Task.Delay(250, TestCancellationToken);
        }

        Assert.NotNull(analyzeResponse);
        var response = analyzeResponse;
        _logger.LogRequest(response);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        Assert.NotNull(response.Tokens);
        var tokens = response.Tokens.Select(t => t.Token).ToList();
        Assert.Equal(new[] { "foo", "bar", "baz" }, tokens);
    }

    [Fact]
    public async Task CanCreateAndDeleteVersionedIndex()
    {
        var index = new VersionedEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();

        await index.ConfigureAsync();
        var existsResponse = await _client.Indices.ExistsAsync(index.VersionedName, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await _client.AssertSingleIndexAlias(index.VersionedName, index.Name);

        await index.DeleteAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.VersionedName, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);

        Assert.Equal(0, await _client.GetAliasIndexCount(index.Name));
    }

    [Fact]
    public async Task CanCreateAndDeleteDailyIndex()
    {
        var index = new DailyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();

        await index.ConfigureAsync();
        var todayDate = DateTime.Now;
        var yesterdayDate = DateTime.Now.SubtractDays(1);
        string todayIndex = index.GetIndex(todayDate);
        string yesterdayIndex = index.GetIndex(yesterdayDate);

        await index.EnsureIndexAsync(todayDate);
        await index.EnsureIndexAsync(yesterdayDate);

        var existsResponse = await _client.Indices.ExistsAsync(todayIndex, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        existsResponse = await _client.Indices.ExistsAsync(yesterdayIndex, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await index.DeleteAsync();

        existsResponse = await _client.Indices.ExistsAsync(todayIndex, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);

        existsResponse = await _client.Indices.ExistsAsync(yesterdayIndex, cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Fact]
    public async Task MaintainOnlyOldIndexesWithNoExistingAliasesAsync()
    {
        _configuration.TimeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow.EndOfYear());

        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12).StartOfMonth()
        };

        await index.EnsureIndexAsync(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12));
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        index.MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.StartOfMonth();
        await DeleteAliasesAsync(index.GetVersionedIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)));

        await index.MaintainAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Fact]
    public async Task MaintainOnlyOldIndexesWithPartialAliasesAsync()
    {
        _configuration.TimeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow.EndOfYear());

        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12).StartOfMonth()
        };

        await index.EnsureIndexAsync(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(11));
        await index.EnsureIndexAsync(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12));
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        index.MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.StartOfMonth();
        await DeleteAliasesAsync(index.GetVersionedIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)));

        await index.MaintainAsync();
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(_configuration.TimeProvider.GetUtcNow().UtcDateTime.SubtractMonths(12)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task DailyAliasMaxAgeAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));

        var index = new DailyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = TimeSpan.FromDays(45)
        };

        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository version1Repository = new EmployeeRepository(index);

        var employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractDays(2)), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        employee = await version1Repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractDays(35)), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeDailyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task MonthlyAliasMaxAgeAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));

        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = TimeSpan.FromDays(90)
        };
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();
        IEmployeeRepository repository = new EmployeeRepository(index);

        var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        var indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        var indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        var aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractDays(2)), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));

        employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.SubtractDays(35)), o => o.ImmediateConsistency());
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        aliasesResponse = await _client.Indices.GetAliasAsync((Indices)index.GetIndex(employee.CreatedUtc), cancellationToken: TestCancellationToken);
        _logger.LogRequest(aliasesResponse);
        Assert.True(aliasesResponse.IsValidResponse);
#if ELASTICSEARCH9
        Assert.NotNull(aliasesResponse.Aliases);
        indices = aliasesResponse.Aliases;
#else
        Assert.NotNull(aliasesResponse.Values);
        indices = aliasesResponse.Values;
#endif
        Assert.Single(indices);
        aliases = indices.Values.Single().Aliases.Select(s => s.Key).ToList();
        aliases.Sort();
        Assert.Equal(GetExpectedEmployeeMonthlyAliases(index, utcNow, employee.CreatedUtc), String.Join(", ", aliases));
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task DailyIndexMaxAgeAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));

        var index = new DailyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = TimeSpan.FromDays(1)
        };
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();

        await index.EnsureIndexAsync(utcNow);
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(utcNow), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await index.EnsureIndexAsync(utcNow.SubtractDays(1));
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(utcNow.SubtractDays(1)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await Assert.ThrowsAsync<ArgumentException>(async () => await index.EnsureIndexAsync(utcNow.SubtractDays(2)));
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(utcNow.SubtractDays(2)), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.False(existsResponse.Exists);
    }

    [Theory]
    [MemberData(nameof(AliasesDatesToCheck))]
    public async Task MonthlyIndexMaxAgeAsync(DateTime utcNow)
    {
        _configuration.TimeProvider = new FakeTimeProvider(new DateTimeOffset(utcNow, TimeSpan.Zero));

        var index = new MonthlyEmployeeIndex(_configuration, 1)
        {
            MaxIndexAge = _configuration.TimeProvider.GetUtcNow().UtcDateTime.EndOfMonth() - _configuration.TimeProvider.GetUtcNow().UtcDateTime.StartOfMonth()
        };
        await index.DeleteAsync();

        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();

        await index.EnsureIndexAsync(utcNow);
        var existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(utcNow), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        await index.EnsureIndexAsync(utcNow.Subtract(index.MaxIndexAge.GetValueOrDefault()));
        existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(utcNow.Subtract(index.MaxIndexAge.GetValueOrDefault())), cancellationToken: TestCancellationToken);
        _logger.LogRequest(existsResponse);
        Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
        Assert.True(existsResponse.Exists);

        var endOfTwoMonthsAgo = utcNow.SubtractMonths(2).EndOfMonth();
        if (utcNow - endOfTwoMonthsAgo >= index.MaxIndexAge.GetValueOrDefault())
        {
            await Assert.ThrowsAsync<ArgumentException>(async () => await index.EnsureIndexAsync(endOfTwoMonthsAgo));
            existsResponse = await _client.Indices.ExistsAsync(index.GetIndex(endOfTwoMonthsAgo), cancellationToken: TestCancellationToken);
            _logger.LogRequest(existsResponse);
            Assert.True(existsResponse.ApiCallDetails is { HasSuccessfulStatusCode: true } or { HttpStatusCode: 404 });
            Assert.False(existsResponse.Exists);
        }
    }

    private static string GetExpectedEmployeeDailyAliases(IIndex index, DateTime utcNow, DateTime indexDateUtc)
    {
        double totalDays = utcNow.Date.Subtract(indexDateUtc.Date).TotalDays;
        var aliases = new List<string> { index.Name, index.GetIndex(indexDateUtc) };
        if (totalDays <= 30)
            aliases.Add($"{index.Name}-last30days");
        if (totalDays <= 7)
            aliases.Add($"{index.Name}-last7days");
        if (totalDays <= 1)
            aliases.Add($"{index.Name}-today");

        aliases.Sort();
        return String.Join(", ", aliases);
    }

    private static string GetExpectedEmployeeMonthlyAliases(IIndex index, DateTime utcNow, DateTime indexDateUtc)
    {
        var aliases = new List<string> { index.Name, index.GetIndex(indexDateUtc) };
        if (new DateTimeRange(utcNow.SubtractDays(1).StartOfMonth(), utcNow.EndOfMonth()).Contains(indexDateUtc))
            aliases.Add($"{index.Name}-today");

        if (new DateTimeRange(utcNow.SubtractDays(7).StartOfMonth(), utcNow.EndOfMonth()).Contains(indexDateUtc))
            aliases.Add($"{index.Name}-last7days");

        if (new DateTimeRange(utcNow.SubtractDays(30).StartOfMonth(), utcNow.EndOfMonth()).Contains(indexDateUtc))
            aliases.Add($"{index.Name}-last30days");

        if (new DateTimeRange(utcNow.SubtractDays(60).StartOfMonth(), utcNow.EndOfMonth()).Contains(indexDateUtc))
            aliases.Add($"{index.Name}-last60days");

        aliases.Sort();
        return String.Join(", ", aliases);
    }

    [Fact]
    public async Task Index_MaintainThenIndexing_ShouldCreateIndexWhenNeeded()
    {
        // Arrange
        var utcNow = new DateTimeOffset(2025, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(utcNow);
        _configuration.TimeProvider = timeProvider;

        var index = new MonthlyEmployeeIndex(_configuration, 2);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());

        // Act
        // Simulate calling MaintainAsync before any documents are indexed
        await index.MaintainAsync();

        // Now index a document
        var repository = new EmployeeRepository(index);
        var employee = await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.UtcDateTime));

        // Assert
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Verify the correct versioned index was created
        string expectedVersionedIndex = index.GetVersionedIndex(utcNow.UtcDateTime);
        var indexExists = await _client.Indices.ExistsAsync(expectedVersionedIndex, cancellationToken: TestCancellationToken);
        Assert.True(indexExists.Exists);

        // Verify the alias exists
        string expectedAlias = index.GetIndex(utcNow.UtcDateTime);
        var aliasExists = await _client.Indices.ExistsAliasAsync(Names.Parse(expectedAlias), cancellationToken: TestCancellationToken);
        Assert.True(aliasExists.Exists);
    }

    [Fact]
    public async Task Index_ParallelOperations_ShouldNotInterfereWithEachOther()
    {
        // Arrange
        var utcNow = new DateTimeOffset(2025, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(utcNow);
        _configuration.TimeProvider = timeProvider;

        var index = new MonthlyEmployeeIndex(_configuration, 2);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());

        // Act
        // Run multiple operations in parallel
        var task1 = index.ConfigureAsync();
        var task2 = Task.Run(async () =>
        {
            var repository = new EmployeeRepository(index);
            return await repository.AddAsync(EmployeeGenerator.Generate(createdUtc: utcNow.UtcDateTime));
        }, TestCancellationToken);
        var task3 = index.MaintainAsync();

        // Wait for all tasks to complete
        await Task.WhenAll(task1, task3);
        var employee = await task2;

        // Assert
        Assert.NotNull(employee);
        Assert.NotNull(employee.Id);

        // Verify the index was created correctly despite the race condition
        string expectedVersionedIndex = "monthly-employees-v2-2025.06";
        string expectedAlias = "monthly-employees-2025.06";

        var indexExistsResponse = await _client.Indices.ExistsAsync(expectedVersionedIndex, cancellationToken: TestCancellationToken);
        Assert.True(indexExistsResponse.Exists, $"Versioned index {expectedVersionedIndex} should exist");

        var aliasResponse = await _client.Indices.GetAliasAsync((Indices)expectedAlias, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.IsValidResponse, $"Alias {expectedAlias} should exist");
    }

    [Fact]
    public async Task EnsureDateIndexAsync_MultipleCallsSimultaneously_ShouldNotThrowException()
    {
        // Arrange
        var utcNow = new DateTimeOffset(2025, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimeProvider(utcNow);
        _configuration.TimeProvider = timeProvider;

        var index = new DailyEmployeeIndex(_configuration, 2);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());

        int concurrency = 20;

        // Act & Assert
        // We expect no exceptions when running multiple tasks concurrently
        await Parallel.ForEachAsync(
            Enumerable.Range(0, concurrency),
            async (_, _) =>
            {
                await index.EnsureIndexAsync(utcNow.UtcDateTime);
            }
        );
    }

    [Fact]
    public async Task EnsuredDates_AddingManyDates_CouldLeakMemory()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());

        var repository = new EmployeeRepository(index);
        const int UNIQUE_DATES = 1000;
        var baseDate = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        // Act
        Employee? lastEmployee = null;
        for (int i = 0; i < UNIQUE_DATES; i++)
        {
            var testDate = baseDate.AddDays(i);
            var employee = EmployeeGenerator.Generate(createdUtc: testDate);
            lastEmployee = await repository.AddAsync(employee);
        }

        Assert.NotNull(lastEmployee);
        Assert.NotNull(lastEmployee.Id);
        var retrieved = await repository.GetByIdAsync(lastEmployee.Id);
        Assert.NotNull(retrieved);
        Assert.Equal(lastEmployee.Id, retrieved.Id);
    }

    [Fact]
    public async Task UpdateAliasesAsync_CreateAliasFailure_ShouldThrow()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        await index.DeleteAsync();

        string indexName = index.GetIndex(DateTime.UtcNow);

        await using AsyncDisposableAction _ = new(async () =>
        {
            await _client.Indices.DeleteAsync(indexName);
            await index.DeleteAsync();
        });

        await _client.Indices.CreateAsync(indexName, d => d
            .Mappings(m => m.Properties(p => p.Keyword("id")))
            .Settings(s => s.NumberOfReplicas(0)), cancellationToken: TestCancellationToken);

        var repository = new EmployeeRepository(index);
        var employee = EmployeeGenerator.Generate(createdUtc: DateTime.UtcNow);

        // Act & Assert: exception type depends on ES transport layer error handling
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => repository.AddAsync(employee));
        Assert.Contains("alias", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void MaxIndexAge_NegativeValue_ShouldThrowArgumentException()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        var negativeTimeSpan = TimeSpan.FromDays(-1);

        // Act
        var ex = Assert.Throws<ArgumentException>(() => index.MaxIndexAge = negativeTimeSpan);

        // Assert
        Assert.Contains("MaxIndexAge must be positive", ex.Message);
    }

    [Fact]
    public void MaxIndexAge_ZeroValue_ShouldThrowArgumentException()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        var zeroTimeSpan = TimeSpan.Zero;

        // Act
        var ex = Assert.Throws<ArgumentException>(() => index.MaxIndexAge = zeroTimeSpan);

        // Assert
        Assert.Contains("MaxIndexAge must be positive", ex.Message);
    }

    [Fact]
    public void MaxIndexAge_ValidValue_ShouldSetSuccessfully()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        var validTimeSpan = TimeSpan.FromDays(30);

        // Act
        index.MaxIndexAge = validTimeSpan;

        // Assert
        Assert.Equal(validTimeSpan, index.MaxIndexAge);
    }

    [Fact]
    public void GetIndexes_LargeTimeRange_ShouldReturnEmptyForExcessivePeriod()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        index.MaxIndexAge = TimeSpan.FromDays(30);
        var startDate = DateTime.UtcNow.AddDays(-100); // 100 days ago
        var endDate = DateTime.UtcNow;

        // Act
        string[] indexes = index.GetIndexes(startDate, endDate);

        // Assert
        Assert.Empty(indexes);
    }

    [Fact]
    public void GetIndexes_ThreeMonthPeriod_ShouldReturnEmptyForDailyIndex()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 2);
        // Use AddDays(-93) instead of AddMonths(-3) because GetTotalMonths() uses
        // an average-days-per-month constant (30.436875), so 3 calendar months may
        // compute to < 3.0 average months depending on the specific months involved.
        var startDate = DateTime.UtcNow.AddDays(-93);
        var endDate = DateTime.UtcNow;

        // Act
        string[] indexes = index.GetIndexes(startDate, endDate);

        // Assert
        Assert.Empty(indexes);
    }

    [Fact]
    public void GetIndexes_OneYearPeriod_ShouldReturnEmptyForMonthlyIndex()
    {
        // Arrange
        var index = new MonthlyEmployeeIndex(_configuration, 2);
        var startDate = DateTime.UtcNow.AddYears(-2);
        var endDate = DateTime.UtcNow;

        // Act
        string[] indexes = index.GetIndexes(startDate, endDate);

        // Assert
        Assert.Empty(indexes); // Should return empty for periods > 1 year
    }

    [Fact]
    public async Task PatchAsync_WhenActionPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new ActionPatch<Employee>(e => e.Name = "Patched");

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenPartialPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new PartialPatch(new { Name = "Patched" });

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenJsonPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patchDoc = new PatchDocument();
        patchDoc.Replace("/name", "Patched");
        var patch = new JsonPatch(patchDoc);

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenScriptPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new ScriptPatch("ctx._source.name = 'Patched';");

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenActionPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        var patch = new ActionPatch<Employee>(e => e.Name = "Patched");

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenPartialPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        var patch = new PartialPatch(new { Name = "Patched" });

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenJsonPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        var patchDoc = new PatchDocument();
        patchDoc.Replace("/name", "Patched");
        var patch = new JsonPatch(patchDoc);

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenScriptPatchAndSingleIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);
        var patch = new ScriptPatch("ctx._source.name = 'Patched';");

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenActionPatchAndMonthlyIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new ActionPatch<LogEvent>(e => e.Value = 99);

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var aliasResponse = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.Exists);
        var indexResponse = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(indexResponse.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenPartialPatchAndMonthlyIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new PartialPatch(new { Value = 99 });

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var aliasResponse = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.Exists);
        var indexResponse = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(indexResponse.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenJsonPatchAndMonthlyIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patchDoc = new PatchDocument();
        patchDoc.Replace("/value", 99);
        var patch = new JsonPatch(patchDoc);

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var aliasResponse = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.Exists);
        var indexResponse = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(indexResponse.Exists);
    }

    [Fact]
    public async Task PatchAsync_WhenScriptPatchAndMonthlyIndexMissing_CreatesIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        string id = ObjectId.GenerateNewId().ToString();
        var patch = new ScriptPatch("ctx._source.value = 99;");

        // Act
        await Assert.ThrowsAsync<DocumentNotFoundException>(async () => await repository.PatchAsync(id, patch));

        // Assert
        var aliasResponse = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(aliasResponse.Exists);
        var indexResponse = await _client.Indices.ExistsAsync(index.GetIndex(id), cancellationToken: TestCancellationToken);
        Assert.True(indexResponse.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenActionPatchAndMonthlyIndexMissing_DoesNotCreateIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        var patch = new ActionPatch<LogEvent>(e => e.Value = 42);

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.False(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenPartialPatchAndMonthlyIndexMissing_DoesNotCreateIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        var patch = new PartialPatch(new { Value = 42 });

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.False(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenJsonPatchAndMonthlyIndexMissing_DoesNotCreateIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        var patchDoc = new PatchDocument();
        patchDoc.Replace("/value", 42);
        var patch = new JsonPatch(patchDoc);

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.False(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_WhenScriptPatchAndMonthlyIndexMissing_DoesNotCreateIndex()
    {
        // Arrange
        var index = new MonthlyLogEventIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new DailyLogEventRepository(index);
        var patch = new ScriptPatch("ctx._source.value = 42;");

        // Act
        await repository.PatchAllAsync(q => q, patch);

        // Assert
        var response = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.False(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_ByQuery_CreatesAllRelevantDailyIndices()
    {
        // Arrange
        var index = new EmployeeIndex(_configuration);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);

        string id1 = ObjectId.GenerateNewId().ToString();
        string id2 = ObjectId.GenerateNewId(DateTime.UtcNow.SubtractDays(1)).ToString();

        // Act
        await repository.PatchAllAsync(q => q.Id(id1, id2), new ActionPatch<Employee>(e => e.Name = "Patched"));

        // Assert
        var response = await _client.Indices.ExistsAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id1), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
        response = await _client.Indices.ExistsAsync(index.GetIndex(id2), cancellationToken: TestCancellationToken);
        Assert.True(response.Exists);
    }

    [Fact]
    public async Task PatchAllAsync_ByQueryAcrossMultipleDays_DoesNotCreateAllRelevantDailyIndices()
    {
        // Arrange
        var index = new DailyEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();
        await using var _ = new AsyncDisposableAction(() => index.DeleteAsync());
        var repository = new EmployeeRepository(index);

        string id1 = ObjectId.GenerateNewId().ToString();
        string id2 = ObjectId.GenerateNewId(DateTime.UtcNow.SubtractDays(1)).ToString();

        // Act
        await repository.PatchAllAsync(q => q.Id(id1, id2), new ActionPatch<Employee>(e => e.Name = "Patched"));

        // Assert
        var aliasResponse = await _client.Indices.ExistsAliasAsync(index.Name, cancellationToken: TestCancellationToken);
        Assert.False(aliasResponse.Exists);
        var indexResponse1 = await _client.Indices.ExistsAsync(index.GetIndex(id1), cancellationToken: TestCancellationToken);
        Assert.False(indexResponse1.Exists);
        var indexResponse2 = await _client.Indices.ExistsAsync(index.GetIndex(id2), cancellationToken: TestCancellationToken);
        Assert.False(indexResponse2.Exists);
    }

    [Fact]
    public async Task CreateIndexAsync_WithInvalidSettings_DoesNotCacheEnsured()
    {
        // Arrange
        var badIndex = new VersionedEmployeeIndex(_configuration, 1,
            createIndex: d => d
                .Settings(s => s
                    .NumberOfReplicas(0)
                    .NumberOfShards(1)
                    .Analysis(a => a.Analyzers(an => an.Custom("broken_analyzer", c => c.Tokenizer("nonexistent_tokenizer")))))
                .Mappings<Employee>(map => map
                    .Dynamic(DynamicMapping.False)
                    .Properties(p => p.Keyword(e => e.CompanyName))),
            createMappings: _ => { });
        await badIndex.DeleteAsync();
        await using AsyncDisposableAction cleanup = new(() => badIndex.DeleteAsync());

        // Act
        await Assert.ThrowsAsync<RepositoryException>(() => badIndex.ConfigureAsync());

        // Assert - index should not exist and a subsequent valid configure should succeed
        var existsResponse = await _client.Indices.ExistsAsync(badIndex.VersionedName, cancellationToken: TestCancellationToken);
        Assert.False(existsResponse.Exists);

        var goodIndex = new VersionedEmployeeIndex(_configuration, 1);
        await using AsyncDisposableAction goodCleanup = new(() => goodIndex.DeleteAsync());
        await goodIndex.ConfigureAsync();

        existsResponse = await _client.Indices.ExistsAsync(goodIndex.VersionedName, cancellationToken: TestCancellationToken);
        Assert.True(existsResponse.Exists);
    }

    [Fact]
    public async Task GetIndexListAsync_WithExistingIndex_ReturnsIndexNames()
    {
        // Arrange
        var index = new VersionedEmployeeIndex(_configuration, 1);
        await index.DeleteAsync();
        await using AsyncDisposableAction _ = new(() => index.DeleteAsync());
        await index.ConfigureAsync();

        // Act
        var utility = new ElasticUtility(_client, _logger);
        var indexes = await utility.GetIndexListAsync();

        // Assert
        Assert.NotNull(indexes);
        Assert.Contains(indexes, i => i.Contains("employees"));
    }

    private bool HasConfigureIndexesCacheMarker()
    {
        return _cache.Keys.Any(k => k.StartsWith(ElasticConfiguration.ConfigureIndexesResourceName + ":", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ConfigureIndexesAsync_ConcurrentCalls_SetsMarker()
    {
        // Arrange
        await _configuration.DeleteIndexesAsync();

        // Act
        var tasks = Enumerable.Range(0, 5)
            .Select(_ => _configuration.ConfigureIndexesAsync())
            .ToList();
        await Task.WhenAll(tasks);

        // Assert
        Assert.True(HasConfigureIndexesCacheMarker());
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WhenMarkerExists_SkipsConfiguration()
    {
        // Arrange
        await _configuration.DeleteIndexesAsync();
        await _configuration.ConfigureIndexesAsync();
        Assert.True(HasConfigureIndexesCacheMarker());

        // Act
        await _configuration.ConfigureIndexesAsync();

        // Assert
        Assert.True(HasConfigureIndexesCacheMarker());
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WithExplicitIndexes_DoesNotSetMarker()
    {
        // Arrange
        await _configuration.DeleteIndexesAsync();

        // Act
        await _configuration.ConfigureIndexesAsync(indexes: _configuration.Indexes);

        // Assert
        Assert.False(HasConfigureIndexesCacheMarker());
    }

    [Fact]
    public async Task DeleteIndexesAsync_WhenMarkerExists_ClearsMarker()
    {
        // Arrange
        await _configuration.ConfigureIndexesAsync();
        Assert.True(HasConfigureIndexesCacheMarker());

        // Act
        await _configuration.DeleteIndexesAsync();

        // Assert
        Assert.False(HasConfigureIndexesCacheMarker());
    }

    [Fact]
    public async Task MaintainIndexesAsync_WhenMarkerExists_PreservesMarker()
    {
        // Arrange
        await _configuration.ConfigureIndexesAsync();
        Assert.True(HasConfigureIndexesCacheMarker());

        // Act
        await _configuration.MaintainIndexesAsync();

        // Assert
        Assert.True(HasConfigureIndexesCacheMarker());
    }

    [Fact]
    public void AddIndex_WithDuplicateIndexName_ThrowsArgumentException()
    {
        // Arrange — fresh config so the index list isn't frozen
        var config = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);

        // Act & Assert
        var ex = Assert.Throws<ArgumentException>(() => config.AddIndex(new EmployeeIndex(config)));
        Assert.Contains("employees", ex.Message);
    }

    [Fact]
    public void AddIndex_WithUniqueIndexNames_Succeeds()
    {
        // Arrange — fresh config registers many unique indexes in its constructor
        var config = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);

        // Assert
        Assert.True(config.Indexes.Count > 2);
    }

    [Fact]
    public void AddIndex_WithDuplicateNameDifferentCase_ThrowsArgumentException()
    {
        // Arrange — fresh config so the index list isn't frozen
        var config = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);

        // Act & Assert — VersionedEmployeeIndex uses the same "employees" alias
        var ex = Assert.Throws<ArgumentException>(() => config.AddIndex(new VersionedEmployeeIndex(config, 1)));
        Assert.Contains("employees", ex.Message);
    }

    [Fact]
    public async Task DeleteAsync_WithDailyIndex_KeepsIndexesItDoesNotOwn()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, name, 2);
        configuration.AddIndex(index);
        configuration.AddIndex(new DailyIndex(configuration, $"{name}-v2"));
        configuration.AddIndex(new Configuration.Index(configuration, $"{name}-v3"));
        configuration.AddIndex(new DailyIndex(configuration, $"audit-{name}"));

        string[] owned = [$"{name}-v1-2024.01.15", $"{name}-v2-2024.01.15", $"{name}-v2-2024.01.15-error", $"reindexed-v9-{name}-v1-2024.01.14"];
        string[] registered = [$"audit-{name}-v1-2024.01.15", $"reindexed-v9-{name}-v2-v1-2024.01.14", $"reindexed-v9-{name}-v2-v1-2024.01.13", $"{name}-v2-v1-2024.01.15", $"{name}-v3"];
        string[] unregistered = [$"{name}-copy1", $"{name}-other", $"{name}-vault", $"{name}-video-v1-2024.01.15"];
        await using var _ = await CreateIndexesAsync([.. owned, .. registered, .. unregistered]);
        await AddAliasesAsync($"audit-{name}-v1-2024.01.15", $"{name}-v1-2024.01.13");
        await AddAliasesAsync($"reindexed-v9-{name}-v1-2024.01.14", $"{name}-v1-2024.01.14");
        await AddAliasesAsync($"{name}-copy1", $"{name}-v1-2024.01.12");
        await AddAliasesAsync($"reindexed-v9-{name}-v2-v1-2024.01.14", $"{name}-v2", $"{name}-v2-v1-2024.01.14");
        await AddAliasesAsync($"reindexed-v9-{name}-v2-v1-2024.01.13", $"{name}-v2", $"{name}-v2-2024.01.13");
        await AddAliasesAsync($"{name}-other", $"{name}-viewers");

        // Act
        await index.DeleteAsync();

        // Assert
        string[] kept = [.. registered, .. unregistered];
        Assert.Equal(kept.Order(StringComparer.Ordinal), await GetIndexNamesAsync(name));
        var warning = Assert.Single(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains($"{name}-v*"));
        Assert.All(kept, i => Assert.Contains(i, warning.Message));
    }

    [Theory]
    [InlineData("delete")]
    [InlineData("maintain")]
    [InlineData("maintain after startup")]
    public async Task DailyIndex_WhenAnotherConfiguredIndexIsAViewOverItsPartitions_DeletesThem(string operation)
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        string partition = $"{name}-v1-2024.01.15";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, name) { MaxIndexAge = TimeSpan.FromDays(1) };
        configuration.AddIndex(index);
        configuration.AddIndex(new Configuration.Index(configuration, $"{name}-today"));
        await using var _ = await CreateIndexesAsync(partition);
        await AddAliasesAsync(partition, name, $"{name}-2024.01.15", $"{name}-today");

        // Act
        if (operation is "maintain after startup")
            await index.MaintainAsync(includeOptionalTasks: false); // Removes the alias of the expired partition.

        await (operation is "delete" ? index.DeleteAsync() : index.MaintainAsync());

        // Assert
        Assert.Empty(await GetIndexNamesAsync(name));
    }

    [Fact]
    public async Task DeleteAsync_WhenOtherIndexDoesNotDeriveFromIndex_KeepsItsPartitions()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, name);
        configuration.AddIndex(index);
        configuration.AddIndex(IndexCompatibilityReaderTests.IndexDecorator.Create(new DailyIndex(configuration, $"{name}-v2")));
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.15", $"{name}-v2-v1-2024.01.15");

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Equal([$"{name}-v2-v1-2024.01.15"], await GetIndexNamesAsync(name));
    }

    [Fact]
    public async Task DeleteAsync_WithVersionedIndexAndNoAlias_KeepsRegisteredIndexNamedLikeAVersion()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new VersionedIndex(configuration, name, 3);
        configuration.AddIndex(index);
        configuration.AddIndex(new Configuration.Index(configuration, $"{name}-v2"));
        await using var _ = await CreateIndexesAsync($"{name}-v2", $"{name}-v3");

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Equal([$"{name}-v2"], await GetIndexNamesAsync(name));
    }

    [Fact]
    public async Task DeleteAsync_WhenAliasPointsToUnversionedIndex_DeletesOldestAndCurrentVersion()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new VersionedIndex(configuration, name, 3);
        configuration.AddIndex(index);
        configuration.AddIndex(new Configuration.Index(configuration, $"{name}-v1"));
        string[] kept = [$"{name}-restored", $"{name}-v1", $"{name}-video"];
        await using var _ = await CreateIndexesAsync([.. kept, $"{name}-v2", $"{name}-v2-error", $"{name}-v3"]);
        await AddAliasesAsync($"{name}-restored", name);

        // Act
        await index.DeleteAsync();

        // Assert
        Assert.Equal(kept, await GetIndexNamesAsync(name));
    }

    [Theory]
    [InlineData("delete", "v2")]
    [InlineData("maintain", "v2")]
    [InlineData("reindex", "v2")]
    [InlineData("delete", "video")]
    [InlineData("maintain", "video")]
    [InlineData("reindex", "video")]
    public async Task DailyIndex_WhenAliasOfAnotherConfiguredIndexPointsToVersionLikeName_LeavesItAlone(string operation, string otherSuffix)
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        string restored = $"{name}-v2-restored";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, name, 3);
        configuration.AddIndex(index);
        configuration.AddIndex(new VersionedIndex(configuration, $"{name}-{otherSuffix}"));
        await using var _ = await CreateIndexesAsync(restored);
        await AddAliasesAsync(restored, $"{name}-{otherSuffix}");
        await using var cleanup = new AsyncDisposableAction(() => index.DeleteAsync());

        // Act
        await (operation switch
        {
            "delete" => index.DeleteAsync(),
            "maintain" => index.MaintainAsync(),
            _ => index.ReindexAsync()
        });

        // Assert
        var response = await _client.Indices.GetAsync(Indices.Parse($"{name}*"), TestCancellationToken);
        Assert.Equal([restored], response.Indices.Keys);
        Assert.Equal([$"{name}-{otherSuffix}"], response.Indices[restored].Aliases!.Keys);
    }

    [Fact]
    public async Task GetCurrentVersionAsync_WhenAliasIsMissing_IgnoresIndexesItDoesNotOwn()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var index = new VersionedIndex(_configuration, name, 2);
        await using var _ = await CreateIndexesAsync($"{name}-v1", $"{name}-viewers");

        // Act & Assert
        Assert.Equal(1, await index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task ConfigureIndexesAsync_WhenCurrentIndexLostItsOriginalName_LogsWarningWithoutQueueingReindex()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        string renamed = $"reindexed-v9-{name}-v1";
        using var index = new VersionedIndex(_configuration, name, 2);
        await using var _ = await CreateIndexesAsync(renamed);
        await AddAliasesAsync(renamed, name);
        await using var cleanup = new AsyncDisposableAction(() => index.DeleteAsync());

        // Act
        await _configuration.ConfigureIndexesAsync([index]);

        // Assert
        Assert.Equal(-1, await index.GetCurrentVersionAsync());
        Assert.Equal(0, (await _workItemQueue.GetQueueStatsAsync()).Enqueued);
        Assert.Contains(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains($"The alias {name} points to an index without a version in its name"));
    }

    [Fact]
    public async Task GetCurrentVersionAsync_WhenAliasIncludesUnversionedIndex_ReturnsVersionOfAlias()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var index = new VersionedIndex(_configuration, name, 3);
        await using var _ = await CreateIndexesAsync($"{name}-v1", $"{name}-v2", $"archive-{name}");
        await AddAliasesAsync($"{name}-v2", name);
        await AddAliasesAsync($"archive-{name}", name);

        // Act & Assert
        Assert.Equal(2, await index.GetCurrentVersionAsync());
    }

    [Theory]
    [InlineData(false, 2, true)]
    [InlineData(false, 3, true)]
    [InlineData(false, 3, false)]
    [InlineData(true, 2, true)]
    [InlineData(true, 3, true)]
    [InlineData(true, 3, false)]
    public async Task ReindexAsync_WhenCurrentIndexWasRenamed_DoesNotCopyRetainedVersion(bool isDaily, int version, bool hasOriginalName)
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        string partition = isDaily ? "-2024.01.15" : String.Empty;
        string retained = $"{name}-v1{partition}";
        string renamed = $"reindexed-v9-{name}-v2{partition}";
        using var index = isDaily ? new DailyIndex(_configuration, name, version) : new VersionedIndex(_configuration, name, version);
        await using var _ = await CreateIndexesAsync(retained, renamed);
        await AddAliasesAsync(renamed, name, $"{name}{partition}");
        if (hasOriginalName)
            await AddAliasesAsync(renamed, $"{name}-v2{partition}");

        await using var cleanup = new AsyncDisposableAction(() => DeleteWildcardIndicesAsync($"{name}-v*"));
        var indexResponse = await _client.IndexAsync(new { Name = "outdated" }, i => i.Index(retained).Refresh(Refresh.True), TestCancellationToken);
        Assert.True(indexResponse.IsValidResponse, indexResponse.DebugInformation);

        // Act
        if (hasOriginalName)
            await index.ReindexAsync();
        else
            await Assert.ThrowsAsync<RepositoryException>(() => index.ReindexAsync());

        // Assert
        var refreshResponse = await _client.Indices.RefreshAsync(name, TestCancellationToken);
        Assert.True(refreshResponse.IsValidResponse, refreshResponse.DebugInformation);
        var countResponse = await _client.CountAsync(c => c.Indices(name), TestCancellationToken);
        Assert.True(countResponse.IsValidResponse, countResponse.DebugInformation);
        Assert.Equal(0, countResponse.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReindexAsync_WhenPartitionsAreOnDifferentVersions_DoesNotCopyRetainedVersion(bool isRenamed)
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var index = new DailyIndex(_configuration, name, 3);
        string current = isRenamed ? $"reindexed-v9-{name}-v2-2024.01.14" : $"{name}-v2-2024.01.14";
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.14", current, $"{name}-v1-2024.01.15");
        await AddAliasesAsync(current, name, $"{name}-2024.01.14");
        if (isRenamed)
            await AddAliasesAsync(current, $"{name}-v2-2024.01.14");

        await AddAliasesAsync($"{name}-v1-2024.01.15", name, $"{name}-2024.01.15");
        await using var cleanup = new AsyncDisposableAction(() => index.DeleteAsync());

        // Act
        await index.ReindexAsync();

        // Assert
        Assert.Equal([$"{name}-v1-2024.01.14", current, $"{name}-v3-2024.01.15"], (await GetIndexNamesAsync(name)).OrderBy(n => n.Replace("reindexed-v9-", ""), StringComparer.Ordinal));

        // Act
        await index.ReindexAsync();

        // Assert
        Assert.Equal([$"{name}-v1-2024.01.14", $"{name}-v3-2024.01.14", $"{name}-v3-2024.01.15"], await GetIndexNamesAsync(name));
    }

    [Fact]
    public async Task GetCurrentVersionAsync_WhenAliasCannotBeRead_Throws()
    {
        // Arrange
        int requests = 0;
        using var configuration = new IndexCompatibilityReaderTests.StubElasticConfiguration(_ => requests++ is 0 ? (503, "{}") : (200, "{}"));
        using var index = new VersionedIndex(configuration, "employees", 2);

        // Act & Assert
        await Assert.ThrowsAsync<RepositoryException>(() => index.GetCurrentVersionAsync());
    }

    [Fact]
    public async Task MaintainAsync_WithDailyIndex_AddsNoAliasesToIndexesItDoesNotOwn()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var index = new DailyIndex(_configuration, name);
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.15", $"{name}-video-v1-2024.01.15");

        // Act
        await index.MaintainAsync();

        // Assert
        var response = await _client.Indices.GetAsync(Indices.Parse($"{name}*"), TestCancellationToken);
        Assert.Equal([name, $"{name}-2024.01.15"], response.Indices[$"{name}-v1-2024.01.15"].Aliases!.Keys.Order(StringComparer.Ordinal));
        Assert.Empty(response.Indices[$"{name}-video-v1-2024.01.15"].Aliases!);
    }

    [Fact]
    public async Task ReindexAsync_WithDailyIndex_KeepsPartitionsOfRegisteredIndexNamedLikeAVersion()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new DailyIndex(configuration, name, 2);
        configuration.AddIndex(index);
        configuration.AddIndex(new DailyIndex(configuration, $"{name}-v1"));
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.15", $"{name}-v1-v1-2024.01.15");
        await AddAliasesAsync($"{name}-v1-v1-2024.01.15", $"{name}-v1");
        await using var cleanup = new AsyncDisposableAction(() => index.DeleteAsync());

        // Act
        await index.ReindexAsync();

        // Assert
        Assert.Equal([$"{name}-v1-v1-2024.01.15", $"{name}-v2-2024.01.15"], await GetIndexNamesAsync(name));
        Assert.DoesNotContain(Log.LogEntries, l => l.LogLevel == LogLevel.Warning && l.Message.Contains($"{name}-v1-v1-2024.01.15"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeleteAsync_WithCustomPartitionNames_DeletesOnlyOwnPartitions(bool expired)
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new SuffixedDailyIndex(configuration, name) { MaxIndexAge = TimeSpan.FromDays(1) };
        configuration.AddIndex(index);
        configuration.AddIndex(new SuffixedDailyIndex(configuration, $"{name}-video"));
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.15-archive", $"{name}-video-v1-2024.01.15-archive");

        // Act
        await (expired ? index.MaintainAsync() : index.DeleteAsync());

        // Assert
        Assert.Equal([$"{name}-video-v1-2024.01.15-archive"], await GetIndexNamesAsync(name));
    }

    [Fact]
    public async Task GetLatestIndexMapping_WithOtherMatchingIndexes_ReturnsMappingOfNewestPartition()
    {
        // Arrange
        string name = $"owner-{Guid.NewGuid():N}";
        using var configuration = new MyAppElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        var index = new SuffixedDailyIndex(configuration, name);
        configuration.AddIndex(index);
        configuration.AddIndex(new DailyIndex(configuration, $"{name}-v1"));
        await using var _ = await CreateIndexesAsync($"{name}-v1-2024.01.14", $"{name}-v1-2024.01.15", $"{name}-v1-backup", $"{name}-v1-v1-2024.01.16");
        var mappingResponse = await _client.Indices.PutMappingAsync<object>(m => m.Indices($"{name}-v1-2024.01.15").Properties(p => p.Keyword("message")), TestCancellationToken);
        Assert.True(mappingResponse.IsValidResponse, mappingResponse.DebugInformation);

        // Act
        var mapping = index.GetLatestMapping();

        // Assert
        Assert.IsType<KeywordProperty>(mapping?.Properties?["message"]);
    }

    private async Task<IEnumerable<string>> GetIndexNamesAsync(string name)
    {
        var response = await _client.Indices.GetAsync(Indices.Parse($"{name}*"), TestCancellationToken);
        Assert.True(response.IsValidResponse, response.DebugInformation);
        return response.Indices.Keys.Order(StringComparer.Ordinal);
    }

    /// <summary>
    /// Finds the version and the date anywhere in the name, so a partition can be named "logs-v1-2024.01.15-archive".
    /// </summary>
    private sealed class SuffixedDailyIndex(IElasticConfiguration configuration, string name) : DailyIndex(configuration, name)
    {
        public TypeMapping? GetLatestMapping() => GetLatestIndexMapping();

        protected override int GetIndexVersion(string name)
        {
            var match = Regex.Match(name, @"-v(\d+)-");
            return match.Success ? Int32.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture) : -1;
        }

        protected override DateTime GetIndexDate(string index)
        {
            var match = Regex.Match(index, @"\d{4}\.\d{2}\.\d{2}");
            return match.Success
                ? DateTime.ParseExact(match.Value, "yyyy.MM.dd", CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal)
                : DateTime.MaxValue;
        }
    }
}
