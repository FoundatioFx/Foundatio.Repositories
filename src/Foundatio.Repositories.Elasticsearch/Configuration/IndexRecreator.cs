using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Transport;
using Foundatio.Lock;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Extensions;
using Foundatio.Utility;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Configuration;

/// <summary>
/// Recreates physical indexes under their own names so that the connected server becomes the version that created them.
/// </summary>
/// <remarks>
/// Elasticsearch cannot rename an index, and a clone keeps the created version of its source. So each index is reindexed into a
/// copy, the copy takes over the aliases while the original is removed, and the copy is cloned back to the original name. The
/// original or a complete copy exists at every step. The request that removes the original also marks the copy as complete with
/// an alias, and it fails when the copy is gone. The next run uses that alias to decide where to continue. Requests are sent as
/// JSON so that aliases are carried over exactly as Elasticsearch returns them.
/// </remarks>
internal sealed class IndexRecreator
{
    private const string CopyPrefix = "foundatio-upgrade-";
    private static readonly TimeSpan _maxPollInterval = TimeSpan.FromSeconds(10);

    private readonly ElasticConfiguration _configuration;
    private readonly ILogger _logger;

    public IndexRecreator(ElasticConfiguration configuration, ILogger logger)
    {
        _configuration = configuration;
        _logger = logger;
    }

    public async Task RecreateOldIndexesAsync(CancellationToken cancellationToken)
    {
        var oldIndexes = await GetOldIndexesAsync(cancellationToken).AnyContext();
        var interrupted = await GetInterruptedAsync(oldIndexes, cancellationToken).AnyContext();
        foreach (string name in oldIndexes.Keys)
            await EnsureCanBeCopiedAsync(name, cancellationToken).AnyContext();

        foreach (var (name, index) in interrupted)
        {
            await using var schemaLock = await LockSchemaAsync(index, cancellationToken).AnyContext();
            await RestoreNameAsync(name, schemaLock, cancellationToken).AnyContext();
        }

        foreach (var (name, index) in oldIndexes)
        {
            await using var schemaLock = await LockSchemaAsync(index, cancellationToken).AnyContext();
            await CopyAsync(index, name, schemaLock, cancellationToken).AnyContext();
            await SwitchToCopyAsync(name, cancellationToken).AnyContext();
            await RestoreNameAsync(name, schemaLock, cancellationToken).AnyContext();
        }
    }

    private async Task<Dictionary<string, Index>> GetOldIndexesAsync(CancellationToken cancellationToken)
    {
        var oldIndexes = new Dictionary<string, Index>();
        foreach (var index in _configuration.Indexes.OfType<Index>())
        {
            var physicalIndexes = await index.GetIndexCompatibilityAsync(cancellationToken).AnyContext();
            foreach (var physicalIndex in physicalIndexes.Where(i => i.RequiresReindex))
                oldIndexes.TryAdd(physicalIndex.Name, index);
        }

        return oldIndexes;
    }

    /// <summary>
    /// Gets the indexes whose original was already removed by a run that stopped.
    /// </summary>
    private async Task<Dictionary<string, Index>> GetInterruptedAsync(Dictionary<string, Index> oldIndexes, CancellationToken cancellationToken)
    {
        var interrupted = new Dictionary<string, Index>();
        var copies = await SendAsync(HttpMethod.GET, $"{CopyPrefix}*?expand_wildcards=all", null, cancellationToken).AnyContext();
        foreach (var (copy, state) in copies.AsObject())
        {
            // The wildcard also finds a finished clone through its alias.
            if (!copy.StartsWith(CopyPrefix, StringComparison.Ordinal))
                continue;

            string name = copy[CopyPrefix.Length..];
            var aliases = state!["aliases"]!.AsObject().Select(a => a.Key).ToArray();
            var index = oldIndexes.GetValueOrDefault(name) ?? _configuration.Indexes.OfType<Index>().FirstOrDefault(i => i.OwnsIndex(name, aliases));
            if (index is null)
                continue;

            if (!aliases.Contains(GetCompleteAlias(name)))
                throw new RepositoryException($"{copy} is an incomplete copy of {name} that was left by a run that stopped, or that another run is using right now. {name} is still the original with every document. If nothing else is running, cancel any reindex task that writes to {copy}, delete {copy}, remove the write block from {name} and run this again.");

            interrupted.Add(name, index);
        }

        return interrupted;
    }

    private async Task EnsureCanBeCopiedAsync(string name, CancellationToken cancellationToken)
    {
        var index = await GetIndexAsync(name, cancellationToken).AnyContext();
        var settings = index["settings"]!["index"]!;

        string? reason = null;
        if (settings["blocks"] is JsonObject blocks && blocks.Any(b => b.Value?.ToString() is "true"))
            reason = $"it has an index block. If the block is not needed, remove the write block from {name} and run this again";
        else if (settings["final_pipeline"] is not null)
            reason = "its final_pipeline would change the documents while they are copied";
        else if (settings["lifecycle"]?["name"] is not null)
            reason = "its lifecycle policy would act on the copy and start over on the new index";
        else if (index["mappings"]?["_source"] is not null)
            reason = "its _source mapping leaves out data that cannot be copied";

        if (reason is not null)
            throw new RepositoryException($"Cannot recreate {name}: {reason}.");

        // Fails when the index is closed or some of its shards are not available.
        await GetCountAsync(name, cancellationToken).AnyContext();
    }

    private async Task<ILock> LockSchemaAsync(Index index, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var schemaLock = await _configuration.LockProvider.AcquireAsync(ElasticReindexer.GetLockName(index.Name), TimeSpan.FromMinutes(20), TimeSpan.FromMinutes(1)).AnyContext();
        return schemaLock ?? throw new RepositoryException($"Cannot recreate the indexes of {index.Name} while it is being reindexed.");
    }

    /// <summary>
    /// Creates a complete, write-blocked copy. The original only gets a write block, which is removed again when this fails.
    /// </summary>
    private async Task CopyAsync(Index index, string name, ILock schemaLock, CancellationToken cancellationToken)
    {
        string copy = GetCopyName(name);
        _logger.LogInformation("Copying {Index} to {Copy}", name, copy);
        await SendAsync(HttpMethod.POST, $"_create_from/{name}/{copy}", new JsonObject(), cancellationToken).AnyContext();

        try
        {
            await BlockWritesAsync(name, cancellationToken).AnyContext();
            await SendAsync(HttpMethod.POST, $"{name}/_refresh", null, cancellationToken).AnyContext();
            await ReindexAsync(index, name, copy, schemaLock, cancellationToken).AnyContext();
            await BlockWritesAsync(copy, cancellationToken).AnyContext();
            await WaitUntilCompleteAsync(copy, name, schemaLock, cancellationToken).AnyContext();
        }
        catch
        {
            await RemoveCopyAsync(name, copy).AnyContext();
            throw;
        }
    }

    private async Task ReindexAsync(Index index, string name, string copy, ILock schemaLock, CancellationToken cancellationToken)
    {
        var source = new JsonObject { ["index"] = name };
        if (index.ReindexBatchSize.HasValue)
            source["size"] = index.ReindexBatchSize.Value;

        // The documents already went through the default pipeline once.
        var body = new JsonObject { ["source"] = source, ["dest"] = new JsonObject { ["index"] = copy, ["pipeline"] = "_none" } };
        string requestsPerSecond = (index.ReindexRequestsPerSecond ?? -1).ToString(CultureInfo.InvariantCulture);
        var started = await SendAsync(HttpMethod.POST, $"_reindex?wait_for_completion=false&refresh=true&slices=auto&requests_per_second={requestsPerSecond}", body, cancellationToken).AnyContext();

        JsonNode? task = null;
        await PollAsync($"copy {name}", schemaLock, async () =>
        {
            task = await _configuration.ResiliencePolicy.ExecuteAsync(async ct => await SendAsync(HttpMethod.GET, $"_tasks/{started["task"]}", null, ct).AnyContext(), cancellationToken).AnyContext();
            return task["completed"]!.GetValue<bool>();
        }, cancellationToken).AnyContext();

        var error = task!["error"] ?? task["response"]?["failures"]?.AsArray().FirstOrDefault()?["cause"];
        if (error is not null)
            throw new RepositoryException($"Error copying {name}: {error["type"]}: {error["reason"]}");
    }

    private async Task RemoveCopyAsync(string name, string copy)
    {
        try
        {
            await CancelReindexAsync(copy).AnyContext();
            await SendAsync(HttpMethod.DELETE, copy, null, CancellationToken.None).AnyContext();
            await SendAsync(HttpMethod.PUT, $"{name}/_settings", new JsonObject { ["index.blocks.write"] = null }, CancellationToken.None).AnyContext();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "{Index} has every document but may still be write-blocked, and {Copy} may still exist: {Message}", name, copy, ex.Message);
        }
    }

    private async Task CancelReindexAsync(string copy)
    {
        var response = await SendAsync(HttpMethod.GET, "_tasks?actions=indices:data/write/reindex&detailed=true&group_by=none", null, CancellationToken.None).AnyContext();
        var running = response["tasks"]!.AsArray().Where(t => t!["parent_task_id"] is null && t["description"]!.ToString().Contains($"[{copy}]", StringComparison.Ordinal));
        foreach (var task in running)
            await SendAsync(HttpMethod.POST, $"_tasks/{task!["node"]}:{task["id"]}/_cancel?wait_for_completion=true", null, CancellationToken.None).AnyContext();
    }

    /// <summary>
    /// Removes the original and marks the copy as complete.
    /// </summary>
    private async Task SwitchToCopyAsync(string name, CancellationToken cancellationToken)
    {
        string copy = GetCopyName(name);
        var original = await GetIndexAsync(name, cancellationToken).AnyContext();
        var markComplete = new JsonObject { ["add"] = new JsonObject { ["index"] = copy, ["alias"] = GetCompleteAlias(name), ["is_hidden"] = true } };
        await ReplaceIndexAsync(name, copy, original["aliases"]!.AsObject(), markComplete, cancellationToken).AnyContext();
    }

    /// <summary>
    /// Clones the copy back to the original name and removes the copy.
    /// </summary>
    private async Task RestoreNameAsync(string name, ILock schemaLock, CancellationToken cancellationToken)
    {
        string copy = GetCopyName(name);
        string completeAlias = GetCompleteAlias(name);
        var indexes = await SendAsync(HttpMethod.GET, $"{copy},{name}?ignore_unavailable=true&expand_wildcards=all", null, cancellationToken).AnyContext();
        var copyState = indexes[copy] ?? throw new RepositoryException($"{copy} was removed by something else while {name} was being recreated.");

        if (indexes[name] is not { } current)
            await CloneAsync(copy, name, completeAlias, copyState["settings"]!["index"]!, cancellationToken).AnyContext();
        else if (current["aliases"]?[completeAlias] is null)
            throw new RepositoryException($"{copy} holds the documents of {name}, but another {name} was created since then, probably by an application that was still running. Stop the application, save anything you need from {name}, delete {name} and run this again.");

        await WaitUntilCompleteAsync(name, copy, schemaLock, cancellationToken).AnyContext();

        var aliases = copyState["aliases"]!.AsObject();
        aliases.Remove(completeAlias);
        var removeMark = new JsonObject { ["remove"] = new JsonObject { ["index"] = name, ["alias"] = completeAlias, ["must_exist"] = true } };
        await ReplaceIndexAsync(copy, name, aliases, removeMark, cancellationToken).AnyContext();
        _logger.LogInformation("Recreated {Index}", name);
    }

    private Task CloneAsync(string copy, string name, string completeAlias, JsonNode copySettings, CancellationToken cancellationToken)
    {
        // The clone API copies every setting except for the replicas.
        var settings = new JsonObject
        {
            ["index.blocks.write"] = null,
            ["index.number_of_replicas"] = copySettings["number_of_replicas"]?.DeepClone()
        };

        if (copySettings["auto_expand_replicas"] is { } autoExpandReplicas)
            settings["index.auto_expand_replicas"] = autoExpandReplicas.DeepClone();

        // Without this alias, the next run could not tell the clone from an index that an application created.
        var aliases = new JsonObject { [completeAlias] = new JsonObject { ["is_hidden"] = true } };
        return SendAsync(HttpMethod.PUT, $"{copy}/_clone/{name}", new JsonObject { ["settings"] = settings, ["aliases"] = aliases }, cancellationToken);
    }

    /// <summary>
    /// Moves the aliases to the replacement and removes the old index in one atomic request.
    /// </summary>
    private Task ReplaceIndexAsync(string oldIndex, string newIndex, JsonObject aliases, JsonObject markAction, CancellationToken cancellationToken)
    {
        var actions = new JsonArray { markAction };
        foreach (var (alias, definition) in aliases)
        {
            var add = definition!.DeepClone().AsObject();
            add["index"] = newIndex;
            add["alias"] = alias;
            actions.Add(new JsonObject { ["add"] = add });
        }

        actions.Add(new JsonObject { ["remove_index"] = new JsonObject { ["index"] = oldIndex } });
        return SendAsync(HttpMethod.POST, "_aliases", new JsonObject { ["actions"] = actions }, cancellationToken);
    }

    private async Task BlockWritesAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.PUT, $"{name}/_block/write", null, cancellationToken).AnyContext();
        if (response["shards_acknowledged"]?.GetValue<bool>() is not true)
            throw new RepositoryException($"Error blocking writes to {name}: not every shard confirmed the block.");
    }

    /// <summary>
    /// Waits until the target is as healthy as its source, which includes the replicas when the source has all of them, and
    /// then makes sure that no document is missing.
    /// </summary>
    private async Task WaitUntilCompleteAsync(string target, string source, ILock schemaLock, CancellationToken cancellationToken)
    {
        string expectedHealth = await GetHealthAsync(source, cancellationToken).AnyContext();
        await PollAsync($"allocate {target}", schemaLock, async () =>
        {
            string health = await GetHealthAsync(target, cancellationToken).AnyContext();
            return health is "green" || health == expectedHealth;
        }, cancellationToken).AnyContext();

        long expectedCount = await GetCountAsync(source, cancellationToken).AnyContext();
        long count = await GetCountAsync(target, cancellationToken).AnyContext();
        if (count < expectedCount)
            throw new RepositoryException($"{source} is complete, but {target} only has {count} of its {expectedCount} documents. Delete {target} if it still exists and run this again.");
    }

    private async Task PollAsync(string action, ILock schemaLock, Func<Task<bool>> isDoneAsync, CancellationToken cancellationToken)
    {
        var interval = TimeSpan.FromMilliseconds(100);
        while (!await isDoneAsync().AnyContext())
        {
            _logger.LogInformation("Waiting for Elasticsearch to {Action}", action);
            await schemaLock.RenewAsync().AnyContext();
            await Task.Delay(interval, _configuration.TimeProvider, cancellationToken).AnyContext();
            interval = interval * 2 < _maxPollInterval ? interval * 2 : _maxPollInterval;
        }
    }

    private async Task<JsonNode> GetIndexAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.GET, name, null, cancellationToken).AnyContext();
        return response[name] ?? throw new RepositoryException($"{name} is no longer an index.");
    }

    private async Task<string> GetHealthAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.GET, $"_cluster/health/{name}", null, cancellationToken).AnyContext();
        return response["status"]!.ToString();
    }

    private async Task<long> GetCountAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.GET, $"{name}/_count", null, cancellationToken).AnyContext();
        return response["count"]!.GetValue<long>();
    }

    private async Task<JsonNode> SendAsync(HttpMethod method, string path, JsonObject? body, CancellationToken cancellationToken)
    {
        var postData = body is null ? null : PostData.String(body.ToJsonString());
        var response = await _configuration.Client.Transport.RequestAsync<JsonResponse>(new EndpointPath(method, path), postData, null, null, cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        var details = response.ApiCallDetails;
        var error = response.Body?["error"];
        bool isMissingShards = response.Body?["_shards"]?["failed"]?.GetValue<int>() > 0;
        if (details.HasSuccessfulStatusCode && response.Body is not null && !isMissingShards)
            return response.Body;

        throw new RepositoryException($"{method} {path} failed with status {details.HttpStatusCode}: {error?["reason"] ?? response.Body?["_shards"] ?? details.OriginalException?.Message}", details.OriginalException);
    }

    private static string GetCopyName(string name) => CopyPrefix + name;

    private static string GetCompleteAlias(string name) => $"{GetCopyName(name)}-complete";
}
