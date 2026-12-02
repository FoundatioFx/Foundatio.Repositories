using System;
using System.Text.Json;
using System.Threading.Tasks;
using Foundatio.Repositories.Elasticsearch.Configuration;
using Foundatio.Repositories.Elasticsearch.Extensions;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Models;
using Foundatio.Repositories.Options;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed partial class SearchAfterRequestTests
{
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    public async Task ScalarQuery_WithLiveCursors_BypassesCache(bool count, bool backward, bool enableInBeforeQuery)
    {
        int searches = 0;
        using var invoker = new StubInvoker(_ => (PageResponse.Replace("\"name\":\"a\"", $"\"name\":\"{++searches}\"").Replace("\"value\":2", $"\"value\":{searches}"), 200));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        bool enablePaging = false;
        repository.BeforeQuery.AddHandler((_, args) =>
        {
            if (enablePaging && enableInBeforeQuery)
                SetCursor(args.Options, backward, searches);
            return Task.CompletedTask;
        });

        async Task<string> ExecuteAsync(bool cursor)
        {
            var options = new CommandOptions<NonIdentityDocument>().Cache("same-key");
            if (cursor && !enableInBeforeQuery)
                SetCursor(options, backward, searches);
            var query = new RepositoryQuery<NonIdentityDocument>();
            return count ? (await repository.CountAsync(query, options)).Total.ToString()
                : (await repository.FindOneAsync(query, options)).Document!.Name;
        }

        Assert.Equal("1", await ExecuteAsync(false));
        enablePaging = true;
        Assert.Equal("2", await ExecuteAsync(true));
        Assert.Equal("3", await ExecuteAsync(true));
        enablePaging = false;
        Assert.Equal("1", await ExecuteAsync(false));
        Assert.Equal(3, invoker.Requests.Count);
        for (int i = 1; i < invoker.Requests.Count; i++)
        {
            using var request = JsonDocument.Parse(invoker.Requests[i].Body!);
            Assert.Equal(i, request.RootElement.GetProperty("search_after")[0].GetInt32());
        }
    }

    private static void SetCursor(ICommandOptions options, bool backward, int cursor)
    {
        options.SearchAfterPaging();
        if (backward)
            options.SearchBefore(cursor);
        else
            options.SearchAfter(cursor);
    }

    [Theory]
    [InlineData("disable", false)]
    [InlineData("disable", true)]
    [InlineData("point-in-time", false)]
    [InlineData("point-in-time", true)]
    [InlineData("restart", false)]
    [InlineData("restart", true)]
    [InlineData("round-trip", false)]
    [InlineData("round-trip", true)]
    public async Task NextPageAsync_WhenLiveSessionIsReset_RejectsWithoutChangingOptions(string change, bool startNewSearch)
    {
        using var invoker = new StubInvoker(endpoint => GetPointInTimeResponse(endpoint, PageResponse));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        var options = new CommandOptions<NonIdentityDocument>().PageLimit(1).SearchAfterPaging();
        var page = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        Assert.True(page.HasMore);
        string? token = page.GetSearchAfterToken();

        ResetLiveSession(options, change);
        if (startNewSearch)
            await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);

        int requests = invoker.Requests.Count;
        int currentPage = options.GetPage();
        var cursor = options.GetSearchAfter();
        var pointInTime = options.GetPointInTimeState();
        await Assert.ThrowsAsync<QueryValidationException>(() => page.NextPageAsync());

        Assert.Equal(requests, invoker.Requests.Count);
        Assert.Equal(currentPage, options.GetPage());
        Assert.Same(cursor, options.GetSearchAfter());
        Assert.Same(pointInTime, options.GetPointInTimeState());
        Assert.Equal(1, page.Page);
        Assert.True(page.HasMore);
        Assert.Equal(token, page.GetSearchAfterToken());
    }

    [Theory]
    [InlineData("disable")]
    [InlineData("point-in-time")]
    [InlineData("restart")]
    [InlineData("round-trip")]
    public async Task NextPageAsync_WhenBeforeQueryResetsLiveSession_RejectsBeforeSearching(string change)
    {
        using var invoker = new StubInvoker(endpoint => GetPointInTimeResponse(endpoint, PageResponse));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        int calls = 0;
        repository.BeforeQuery.AddHandler((_, args) =>
        {
            if (++calls is 2)
                ResetLiveSession(args.Options, change);
            return Task.CompletedTask;
        });
        var options = new CommandOptions<NonIdentityDocument>().PageLimit(1).SearchAfterPaging();
        var page = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        string? token = page.GetSearchAfterToken();
        int requests = invoker.Requests.Count;

        await Assert.ThrowsAsync<QueryValidationException>(() => page.NextPageAsync());

        Assert.Equal(requests, invoker.Requests.Count);
        Assert.Equal(1, page.Page);
        Assert.True(page.HasMore);
        Assert.Equal(token, page.GetSearchAfterToken());
        options.SearchAfterPaging(false).SearchAfterPaging();
        var restarted = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        Assert.Equal(1, restarted.Page);
        Assert.Equal(requests + 1, invoker.Requests.Count);
    }

    [Theory]
    [InlineData("disable")]
    [InlineData("point-in-time")]
    [InlineData("restart")]
    [InlineData("round-trip")]
    public async Task NextPageAsync_WhenAfterQueryResetsLiveSession_RejectsOriginalResults(string change)
    {
        using var invoker = new StubInvoker(endpoint => GetPointInTimeResponse(endpoint, PageResponse));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        repository.AfterQuery.AddHandler((_, args) =>
        {
            ResetLiveSession(args.Options, change);
            return Task.CompletedTask;
        });
        var options = new CommandOptions<NonIdentityDocument>().PageLimit(1).SearchAfterPaging();
        var page = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        Assert.True(page.HasMore);
        int requests = invoker.Requests.Count;

        await Assert.ThrowsAsync<QueryValidationException>(() => page.NextPageAsync());

        Assert.Equal(requests, invoker.Requests.Count);
        Assert.Equal(1, page.Page);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task NextPageAsync_WhenLivePagingIsReapplied_ContinuesSameSession(bool specifyMode, bool beforeQuery)
    {
        using var invoker = new StubInvoker(endpoint => GetPointInTimeResponse(endpoint, PageResponse));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        var options = new CommandOptions<NonIdentityDocument>().PageLimit(1).SearchAfterPaging();
        var page = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        void Reapply(ICommandOptions currentOptions)
        {
            if (specifyMode)
                currentOptions.SearchAfterPaging(SearchAfterPagingMode.Live);
            else
                currentOptions.SearchAfterPaging();
        }
        if (beforeQuery)
        {
            repository.BeforeQuery.AddHandler((_, args) =>
            {
                Reapply(args.Options);
                return Task.CompletedTask;
            });
        }
        else
        {
            Reapply(options);
        }

        Assert.True(await page.NextPageAsync());

        Assert.Equal(2, page.Page);
        Assert.Equal(2, invoker.Requests.Count);
        using var request = JsonDocument.Parse(invoker.Requests[1].Body!);
        Assert.Equal(1, request.RootElement.GetProperty("search_after")[0].GetInt32());
        Assert.False(request.RootElement.TryGetProperty("pit", out _));
    }

    [Fact]
    public async Task NextPageAsync_WhenLiveSearchFails_RetriesSameCursorAndPage()
    {
        int searches = 0;
        using var invoker = new StubInvoker(endpoint => ++searches is 2
            ? GetPointInTimeResponse(endpoint, ErrorResponse, 500)
            : GetPointInTimeResponse(endpoint, PageResponse));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<NonIdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository(index);
        var options = new CommandOptions<NonIdentityDocument>().PageLimit(1).SearchAfterPaging();
        var page = await repository.FindAsync(new RepositoryQuery<NonIdentityDocument>(), options);
        string? token = page.GetSearchAfterToken();

        await Assert.ThrowsAsync<DocumentException>(() => page.NextPageAsync());

        Assert.Equal(1, page.Page);
        Assert.True(page.HasMore);
        Assert.Equal(token, page.GetSearchAfterToken());
        Assert.True(await page.NextPageAsync());
        Assert.Equal(2, page.Page);
        Assert.Equal(3, invoker.Requests.Count);
        Assert.Equal(invoker.Requests[1].Body, invoker.Requests[2].Body);
        Assert.DoesNotContain(invoker.Requests, request => request.Path.EndsWith("/_pit", StringComparison.Ordinal));
    }

    private static void ResetLiveSession(ICommandOptions options, string change)
    {
        switch (change)
        {
            case "disable":
                options.SearchAfterPaging(false);
                break;
            case "point-in-time":
                options.SearchAfterPaging(SearchAfterPagingMode.PointInTime);
                break;
            case "restart":
                options.SearchAfterPaging(false).SearchAfterPaging();
                break;
            case "round-trip":
                options.SearchAfterPaging(SearchAfterPagingMode.PointInTime).SearchAfterPaging(SearchAfterPagingMode.Live);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(change), change, "Unknown session change.");
        }
    }

    public static TheoryData<string, bool, bool> IncompleteScalarSearchCases
    {
        get
        {
            var cases = new TheoryData<string, bool, bool>();
            foreach (string operation in new[] { "find-one", "count", "exists" })
                foreach (bool timedOut in new[] { false, true })
                    foreach (bool enableInBeforeQuery in new[] { false, true })
                        cases.Add(operation, timedOut, enableInBeforeQuery);
            return cases;
        }
    }

    [Theory]
    [MemberData(nameof(IncompleteScalarSearchCases))]
    public async Task ScalarQuery_WithIncompleteLiveCursorSearch_Throws(string operation, bool timedOut, bool enableInBeforeQuery)
    {
        string response = timedOut ? PageResponse.Replace("\"timed_out\":false", "\"timed_out\":true")
            : PageResponse.Replace("\"successful\":1,\"failed\":0", "\"successful\":0,\"failed\":1");
        using var invoker = new StubInvoker(_ => (response, 200));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<IdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository<IdentityDocument>(index);
        var options = new CommandOptions<IdentityDocument>();
        int afterQueries = 0;
        repository.AfterQuery.AddHandler((_, _) =>
        {
            afterQueries++;
            return Task.CompletedTask;
        });
        if (enableInBeforeQuery)
            repository.BeforeQuery.AddHandler((_, args) =>
            {
                args.Options.SearchAfter(1);
                return Task.CompletedTask;
            });
        else
            options.SearchAfter(1);

        var exception = await Assert.ThrowsAsync<DocumentException>(() => ExecuteScalarAsync(repository, operation, options));

        Assert.Contains(timedOut ? "timed_out=True" : "failed shards=1", exception.Message);
        Assert.Equal(0, afterQueries);
        var request = Assert.Single(invoker.Requests);
        Assert.Contains("allow_partial_search_results=false", request.Query);
    }

    public static TheoryData<string, string, bool> IncompatibleScalarPagingCases
    {
        get
        {
            var cases = new TheoryData<string, string, bool>();
            foreach (string operation in new[] { "find-one", "count", "exists" })
                foreach (string mode in new[] { "snapshot", "async-submit", "async-poll" })
                    foreach (bool enableInBeforeQuery in new[] { false, true })
                        cases.Add(operation, mode, enableInBeforeQuery);
            return cases;
        }
    }

    [Theory]
    [MemberData(nameof(IncompatibleScalarPagingCases))]
    public async Task ScalarQuery_WithIncompatibleLivePaging_RejectsBeforeRequest(string operation, string mode, bool enableInBeforeQuery)
    {
        using var invoker = new StubInvoker(_ => (PageResponse, 200));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<IdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository<IdentityDocument>(index);
        var options = new CommandOptions<IdentityDocument>();
        switch (mode)
        {
            case "snapshot":
                options.SnapshotPaging();
                break;
            case "async-submit":
                options.AsyncQuery(TimeSpan.Zero);
                break;
            case "async-poll":
                options.AsyncQueryId("async-id");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown paging mode.");
        }
        if (enableInBeforeQuery)
            repository.BeforeQuery.AddHandler((_, args) =>
            {
                args.Options.SearchAfterPaging();
                return Task.CompletedTask;
            });
        else
            options.SearchAfterPaging();

        await Assert.ThrowsAsync<QueryValidationException>(() => ExecuteScalarAsync(repository, operation, options));

        Assert.Empty(invoker.Requests);
    }

    [Theory]
    [InlineData("find-one", false)]
    [InlineData("find-one", true)]
    [InlineData("count", false)]
    [InlineData("count", true)]
    [InlineData("exists", false)]
    [InlineData("exists", true)]
    public async Task ScalarQuery_WithCompleteLiveCursorSearch_ReturnsResult(string operation, bool enableInBeforeQuery)
    {
        using var invoker = new StubInvoker(_ => (PageResponse, 200));
        using var configuration = new StubConfiguration(invoker);
        using var index = new Index<IdentityDocument>(configuration, "test-index");
        using var repository = new StubRepository<IdentityDocument>(index);
        var options = new CommandOptions<IdentityDocument>();
        if (enableInBeforeQuery)
            repository.BeforeQuery.AddHandler((_, args) =>
            {
                args.Options.SearchAfter(1);
                return Task.CompletedTask;
            });
        else
            options.SearchAfter(1);

        var result = await ExecuteScalarAsync(repository, operation, options);

        switch (operation)
        {
            case "find-one":
                Assert.Equal("1", Assert.IsType<FindHit<IdentityDocument>>(result).Id);
                break;
            case "count":
                Assert.Equal(2, Assert.IsType<CountResult>(result).Total);
                break;
            case "exists":
                Assert.True(Assert.IsType<bool>(result));
                break;
        }
        var request = Assert.Single(invoker.Requests);
        Assert.Contains("allow_partial_search_results=false", request.Query);
    }

    private static async Task<object> ExecuteScalarAsync(StubRepository<IdentityDocument> repository, string operation, ICommandOptions options)
    {
        var query = new RepositoryQuery<IdentityDocument>();
        return operation switch
        {
            "find-one" => await repository.FindOneAsync(query, options),
            "count" => await repository.CountAsync(query, options),
            "exists" => await repository.ExistsAsync(query, options),
            _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, "Unknown scalar operation.")
        };
    }
}
