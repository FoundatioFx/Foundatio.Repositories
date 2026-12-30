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
/// an alias, which the next run uses to decide where to continue. An index is only removed by an atomic alias request that also
/// needs a unique alias on the index that stays, so a run that was replaced by another one cannot remove anything. The clone
/// stays write-blocked until it was compared with the copy. Requests are sent as JSON so that aliases are carried over exactly
/// as Elasticsearch returns them.
/// </remarks>
internal sealed class IndexRecreator
{
    private const string CopyPrefix = "foundatio-upgrade-";
    private static readonly string[] _vectorTypes = ["dense_vector", "rank_vectors", "semantic_text", "sparse_vector"];

    // Elasticsearch 7.10 and later also add the tier to new indexes.
    private static readonly string[] _newIndexSettings = ["index.creation_date", "index.provided_name", "index.uuid", "index.version.created", "index.routing.allocation.include._tier_preference"];
    private static readonly TimeSpan _maxPollInterval = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan _maxAllocationDelay = TimeSpan.FromMinutes(15);

    private readonly ElasticConfiguration _configuration;
    private readonly ILogger _logger;

    public IndexRecreator(ElasticConfiguration configuration, ILogger logger)
    {
        _configuration = configuration;
        _logger = logger;
    }

    public async Task RecreateOldIndexesAsync(CancellationToken cancellationToken)
    {
        // An index with such a name could not be told apart from a copy.
        if (_configuration.Indexes.FirstOrDefault(i => i.Name.StartsWith(CopyPrefix, StringComparison.Ordinal)) is { } reserved)
            throw new RepositoryException($"Cannot recreate indexes while {reserved.Name} is configured, because names that start with {CopyPrefix} are reserved for copies.");

        var oldIndexes = await GetOldIndexesAsync(cancellationToken).AnyContext();
        await EnsureHasPrivilegesAsync(oldIndexes.Keys, cancellationToken).AnyContext();

        foreach (var (name, index) in await GetInterruptedAsync(oldIndexes, cancellationToken).AnyContext())
        {
            await using var schemaLock = await LockSchemaAsync(index, cancellationToken).AnyContext();
            await RestoreNameAsync(name, schemaLock).AnyContext();
        }

        // An index that was just finished is old again when Elasticsearch was upgraded after the run stopped.
        oldIndexes = await GetOldIndexesAsync(cancellationToken).AnyContext();
        foreach (string name in oldIndexes.Keys)
            await EnsureCanBeRecreatedAsync(name, cancellationToken).AnyContext();

        foreach (var (name, index) in oldIndexes)
        {
            await using var schemaLock = await LockSchemaAsync(index, cancellationToken).AnyContext();

            // The index could have changed while the indexes before it were recreated.
            await EnsureCanBeRecreatedAsync(name, cancellationToken).AnyContext();
            await ReplaceWithCopyAsync(index, name, schemaLock, cancellationToken).AnyContext();
            await RestoreNameAsync(name, schemaLock).AnyContext();
        }
    }

    private async Task<Dictionary<string, Index>> GetOldIndexesAsync(CancellationToken cancellationToken)
    {
        var oldIndexes = new Dictionary<string, Index>();
        foreach (var index in _configuration.Indexes.Select(Index.GetNamingRules))
        {
            // A copy without its original has the aliases of the application, so it is reported too.
            var physicalIndexes = await index.GetIndexCompatibilityAsync(cancellationToken).AnyContext();
            foreach (var physicalIndex in physicalIndexes.Where(i => i.RequiresReindex && !i.Name.StartsWith(CopyPrefix, StringComparison.Ordinal)))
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
            // The wildcard also finds an original or a clone through the alias of a run.
            if (!copy.StartsWith(CopyPrefix, StringComparison.Ordinal))
                continue;

            string name = copy[CopyPrefix.Length..];
            var aliases = state!["aliases"]!.AsObject().Select(a => a.Key).ToArray();
            var index = oldIndexes.GetValueOrDefault(name) ?? _configuration.Indexes.Select(Index.GetNamingRules).FirstOrDefault(i => aliases.Contains(i.Name) || i.OwnsIndex(name, aliases));
            if (index is null)
            {
                _logger.LogWarning("{Copy} was left by a run that stopped and can be the only copy of {Index}, which no configured index owns. Do not delete it, but run this again with a configuration that has {Index}", copy, name, name);
                continue;
            }

            bool isComplete = aliases.Contains(GetCompleteAlias(name));
            if (!isComplete && !oldIndexes.ContainsKey(name))
                throw new RepositoryException($"{copy} is an incomplete copy of {name}, but something else removed {name}. Save the documents of {copy} that you still need before you delete it, and run this again.");

            if (!isComplete)
                throw new RepositoryException($"{copy} is an incomplete copy of {name} that was left by a run that stopped, or that another run is using right now. Every document is still in {name}. If nothing else is running, cancel any reindex task that writes to {copy}, delete {copy}, remove the write block from {name} and run this again.");

            interrupted.Add(name, index);
        }

        return interrupted;
    }

    private async Task EnsureCanBeRecreatedAsync(string name, CancellationToken cancellationToken)
    {
        if (GetReasonNotToRecreate(await GetIndexAsync(name, cancellationToken).AnyContext()) is { } reason)
            throw new RepositoryException($"Cannot recreate {name}: {reason}.");

        // Fails when the index is closed or some of its shards are not available.
        await GetCountAsync(name, cancellationToken).AnyContext();
    }

    private static string? GetReasonNotToRecreate(JsonNode index)
    {
        var settings = index["settings"]!["index"]!;
        if (index["data_stream"] is not null)
            return "it belongs to a data stream";

        if (settings["xpack"]?["ccr"]?["following_index"]?.ToString() is "true")
            return "it follows an index of another cluster";

        if (settings["frozen"]?.ToString() is "true")
            return "it was frozen by Elasticsearch 7, so its documents are not searched or copied. Call POST _unfreeze on it and run this again";

        if (settings["blocks"] is JsonObject blocks && blocks.Any(b => b.Value?.ToString() is "true"))
            return "it has an index block. If the block is not needed, remove the write block from it and run this again";

        if (settings["final_pipeline"] is not null)
            return "its final_pipeline would change the documents while they are copied";

        if (settings["lifecycle"]?["name"] is not null)
            return "its lifecycle policy would act on the copy and start over on the new index";

        if (settings["mode"]?.ToString() is not (null or "standard"))
            return "its index mode does not keep documents exactly as they were indexed";

        if (settings["mapping"]?["source"]?["mode"]?.ToString() is not (null or "stored") || index["mappings"]?["_source"] is not null)
            return "its _source mapping does not keep documents exactly as they were indexed";

        string mappings = index["mappings"]!.ToJsonString();
        if (_vectorTypes.Any(type => mappings.Contains($"\"type\":\"{type}\"", StringComparison.Ordinal)))
            return "it has a vector field, which newer indexes leave out of the documents that they return";

        return null;
    }

    private async Task EnsureHasPrivilegesAsync(IEnumerable<string> oldIndexes, CancellationToken cancellationToken)
    {
        var info = await SendAsync(HttpMethod.GET, "_xpack?categories=features", null, cancellationToken).AnyContext();
        if (info["features"]?["security"]?["enabled"]?.GetValue<bool>() is not true)
            return;

        // Elasticsearch leaves out indexes that the credentials cannot see, so the patterns are checked too.
        var names = _configuration.Indexes.Select(Index.GetNamingRules).SelectMany(i => new[] { i.Name, i.PhysicalIndexPattern }).Append($"{CopyPrefix}*").ToHashSet();
        foreach (string name in oldIndexes)
        {
            var index = await GetIndexAsync(name, cancellationToken).AnyContext();
            names.Add(name);
            names.UnionWith(index["aliases"]!.AsObject().Select(a => a.Key));
        }

        var body = new JsonObject
        {
            ["cluster"] = new JsonArray("monitor", "cancel_task"),
            ["index"] = new JsonArray(new JsonObject
            {
                ["names"] = new JsonArray(names.Select(n => (JsonNode)n).ToArray()),
                ["privileges"] = new JsonArray("manage", "read", "write")
            })
        };
        var result = await SendAsync(HttpMethod.GET, "_security/user/_has_privileges", body, cancellationToken).AnyContext();
        if (result["has_all_requested"]!.GetValue<bool>())
            return;

        var missing = GetMissing(result["cluster"]!).Concat(result["index"]!.AsObject().SelectMany(i => GetMissing(i.Value!).Select(p => $"{p} on {i.Key}")));
        throw new RepositoryException($"Cannot recreate indexes because the credentials do not have these privileges: {String.Join(", ", missing)}.");

        static IEnumerable<string> GetMissing(JsonNode privileges) => privileges.AsObject().Where(p => !p.Value!.GetValue<bool>()).Select(p => p.Key);
    }

    private async Task<ILock> LockSchemaAsync(Index index, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var schemaLock = await _configuration.LockProvider.TryAcquireAsync(ElasticReindexer.GetLockName(index.Name), TimeSpan.FromMinutes(20), TimeSpan.Zero).AnyContext();
        return schemaLock ?? throw new RepositoryException($"Cannot recreate the indexes of {index.Name}, because something else is reindexing or recreating them. If nothing is, the process that did was stopped, and its lock expires within 20 minutes.");
    }

    /// <summary>
    /// Removes the original after making a complete, write-blocked copy. A failure removes the copy and the write block again.
    /// </summary>
    private async Task ReplaceWithCopyAsync(Index index, string name, ILock schemaLock, CancellationToken cancellationToken)
    {
        string copy = GetCopyName(name);
        _logger.LogInformation("Copying {Index} to {Copy}", name, copy);

        // Fails when another run is already using the copy.
        await SendAsync(HttpMethod.POST, $"_create_from/{Escape(name)}/{Escape(copy)}", new JsonObject(), cancellationToken).AnyContext();

        string runAlias = CreateRunAlias(copy);
        try
        {
            // A stopped run leaves its alias on the original. Without it, that run cannot remove this copy if it continues later.
            var aliases = (await GetIndexAsync(name, CancellationToken.None).AnyContext())["aliases"]!.AsObject();
            var stoppedRuns = aliases.Where(a => IsRunAlias(copy, a.Key)).Select(a => RemoveAlias(name, a.Key));

            // Elasticsearch refuses this when the credentials can only see a part of the documents or fields.
            await UpdateAliasesAsync([.. stoppedRuns, AddAlias(name, runAlias), AddAlias(copy, runAlias)]).AnyContext();
            if (!await HasSameDefinitionAsync(name, copy, cancellationToken).AnyContext())
                throw new RepositoryException($"Elasticsearch did not create {copy} with the definition of {name}, probably because of an index template that matches every index. Add an empty index template for {CopyPrefix}* with a higher priority and run this again.");

            await BlockWritesAsync(name, cancellationToken).AnyContext();
            await SendAsync(HttpMethod.POST, $"{Escape(name)}/_refresh", null, cancellationToken).AnyContext();
            var before = await GetIndexAsync(name, cancellationToken).AnyContext();
            string lastChange = await GetLastChangeAsync(name, cancellationToken).AnyContext();
            await ReindexAsync(index, name, copy, schemaLock, cancellationToken).AnyContext();
            await BlockWritesAsync(copy, cancellationToken).AnyContext();
            await WaitUntilAllocatedAsync(copy, name, schemaLock, cancellationToken).AnyContext();
            await EnsureSameCountAsync(copy, name, cancellationToken).AnyContext();

            var original = await GetIndexAsync(name, cancellationToken).AnyContext();
            bool hasSameDefinition = JsonNode.DeepEquals(original["settings"], before["settings"]) && JsonNode.DeepEquals(original["mappings"], before["mappings"]);
            if (!IsWriteBlocked(original) || !hasSameDefinition || !String.Equals(await GetLastChangeAsync(name, cancellationToken).AnyContext(), lastChange))
                throw new RepositoryException($"{name} was changed by something else while it was being copied. Stop everything that uses it and run this again.");

            if (!await HasSameDefinitionAsync(name, copy, cancellationToken).AnyContext())
                throw new RepositoryException($"The documents of {name} have fields that its mappings do not have, and Elasticsearch added them to {copy}. Add these fields to the mappings of {name}, or set dynamic to false there, and run this again.");

            await ReplaceIndexAsync(name, copy, copy, original["aliases"]!.AsObject(), [RemoveAlias(copy, runAlias), AddAlias(copy, GetCompleteAlias(name))]).AnyContext();
        }
        catch (Exception ex)
        {
            if (!await TryRemoveCopyAsync(name, copy, runAlias).AnyContext())
                throw CreateUnfinishedException(name, ex);

            throw;
        }
    }

    /// <summary>
    /// Index templates can add settings, mappings and aliases to the copy, such as a pipeline that changes documents, and copying
    /// a document can add fields to the mappings.
    /// </summary>
    private async Task<bool> HasSameDefinitionAsync(string name, string copy, CancellationToken cancellationToken)
    {
        var indexes = await SendAsync(HttpMethod.GET, $"{Escape(name)},{Escape(copy)}?flat_settings=true", null, cancellationToken).AnyContext();
        var original = indexes[name]!;
        var created = indexes[copy]!;
        bool hasSameSettings = created["settings"]!.AsObject().All(s => _newIndexSettings.Contains(s.Key) || JsonNode.DeepEquals(s.Value, original["settings"]![s.Key]));
        bool hasOnlyRunAlias = created["aliases"]!.AsObject().Count is 1;
        return hasSameSettings && hasOnlyRunAlias && JsonNode.DeepEquals(original["mappings"], created["mappings"]);
    }

    /// <summary>
    /// Gets the last sequence number of every shard, which grows with every write.
    /// </summary>
    private async Task<string> GetLastChangeAsync(string name, CancellationToken cancellationToken)
    {
        var stats = await SendAsync(HttpMethod.GET, $"{Escape(name)}/_stats/docs?level=shards", null, cancellationToken).AnyContext();
        var shards = stats["indices"]![name]!["shards"]!.AsObject().OrderBy(s => s.Key, StringComparer.Ordinal);
        return String.Join(',', shards.Select(s => s.Value!.AsArray().Max(copy => copy!["seq_no"]!["max_seq_no"]!.GetValue<long>())));
    }

    private async Task ReindexAsync(Index index, string name, string copy, ILock schemaLock, CancellationToken cancellationToken)
    {
        var source = new JsonObject { ["index"] = name };
        if (index.ReindexBatchSize.HasValue)
            source["size"] = index.ReindexBatchSize.Value;

        // The documents already went through the default pipeline once. Creating them fails when something else writes to the copy.
        var body = new JsonObject { ["source"] = source, ["dest"] = new JsonObject { ["index"] = copy, ["op_type"] = "create", ["pipeline"] = "_none" } };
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

    private async Task<bool> TryRemoveCopyAsync(string name, string copy, string runAlias)
    {
        try
        {
            var original = await GetIndexAsync(name, CancellationToken.None).AnyContext();
            if (original["aliases"]![runAlias] is null)
                throw new RepositoryException($"Another run uses {copy}.");

            await CancelReindexAsync(copy).AnyContext();

            // Fails when the original was already removed or another run took over.
            await UpdateAliasesAsync([RemoveAlias(name, runAlias), RemoveIndex(copy)]).AnyContext();
            await AllowWritesAsync(name).AnyContext();
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Could not remove {Copy} and restore {Index}: {Message}", copy, name, ex.Message);
            return false;
        }
    }

    private async Task CancelReindexAsync(string copy)
    {
        string[] running = await GetReindexTasksAsync(copy).AnyContext();
        if (running.Length is 0)
            return;

        foreach (string task in running)
            await SendAsync(HttpMethod.POST, $"_tasks/{task}/_cancel?wait_for_completion=true", null, CancellationToken.None).AnyContext();

        // The response is the same when the task just finished and when its node did not answer, so only the list tells whether it stopped.
        if ((await GetReindexTasksAsync(copy).AnyContext()).Length > 0)
            throw new RepositoryException($"A reindex task still writes to {copy}.");
    }

    private async Task<string[]> GetReindexTasksAsync(string copy)
    {
        var response = await SendAsync(HttpMethod.GET, "_tasks?actions=indices:data/write/reindex&detailed=true&group_by=none", null, CancellationToken.None).AnyContext();

        // The request succeeds even when some nodes did not answer.
        if ((response["node_failures"] ?? response["task_failures"]) is { } failures)
            throw new RepositoryException($"Elasticsearch could not list every reindex task: {failures.ToJsonString()}");

        var tasks = response["tasks"]!.AsArray().Where(t => t!["parent_task_id"] is null && t["description"]!.ToString().Contains($"[{copy}]", StringComparison.Ordinal));
        return tasks.Select(t => $"{t!["node"]}:{t["id"]}").ToArray();
    }

    /// <summary>
    /// Clones the copy back to the original name and removes the copy. This cannot be canceled, because there is no index with
    /// the original name until it is done.
    /// </summary>
    private async Task RestoreNameAsync(string name, ILock schemaLock)
    {
        string copy = GetCopyName(name);
        try
        {
            var indexes = await SendAsync(HttpMethod.GET, $"{Escape(copy)},{Escape(name)}?ignore_unavailable=true&expand_wildcards=all", null, CancellationToken.None).AnyContext();
            var copyState = indexes[copy] ?? throw new RepositoryException($"{copy} was removed by something else.");
            var clone = indexes[name] ?? await CloneAsync(copy, name, copyState["settings"]!["index"]!).AnyContext();
            string cloneAlias = clone["aliases"]!.AsObject().Select(a => a.Key).FirstOrDefault(a => IsRunAlias(copy, a))
                ?? throw new RepositoryException($"Another {name} was created since the original was removed, probably by an application that was still running. Stop the application, save anything you need from {name}, delete {name} and run this again.");

            await WaitUntilAllocatedAsync(name, copy, schemaLock, CancellationToken.None).AnyContext();

            // Without the block, a run that stopped already compared the clone, and an application could have changed it since then.
            if (IsWriteBlocked(clone))
            {
                await EnsureSameCountAsync(name, copy, CancellationToken.None).AnyContext();
                await AllowWritesAsync(name).AnyContext();
            }

            await ReplaceIndexAsync(copy, name, copy, copyState["aliases"]!.AsObject(), [RemoveAlias(name, cloneAlias)]).AnyContext();
            _logger.LogInformation("Recreated {Index}", name);
        }
        catch (Exception ex)
        {
            throw CreateUnfinishedException(name, ex);
        }
    }

    private static RepositoryException CreateUnfinishedException(string name, Exception exception)
    {
        string copy = GetCopyName(name);
        return new RepositoryException($"{name} is not finished. If {copy} exists, it can be the only copy, so do not delete {copy}. Run this again before you start an application. The cause was: {exception.Message}", exception);
    }

    private async Task<JsonNode> CloneAsync(string copy, string name, JsonNode copySettings)
    {
        // The clone API copies every setting except for the replicas.
        var settings = new JsonObject { ["index.number_of_replicas"] = copySettings["number_of_replicas"]?.DeepClone() };
        if (copySettings["auto_expand_replicas"] is { } autoExpandReplicas)
            settings["index.auto_expand_replicas"] = autoExpandReplicas.DeepClone();

        // Without this alias, the next run could not tell the clone from an index that an application created.
        var aliases = new JsonObject { [CreateRunAlias(copy)] = new JsonObject { ["is_hidden"] = true } };
        await SendAsync(HttpMethod.PUT, $"{Escape(copy)}/_clone/{Escape(name)}?wait_for_active_shards=0", new JsonObject { ["settings"] = settings, ["aliases"] = aliases }, CancellationToken.None).AnyContext();
        return await GetIndexAsync(name, CancellationToken.None).AnyContext();
    }

    /// <summary>
    /// Moves the aliases to the replacement and removes the old index in one atomic request.
    /// </summary>
    private Task ReplaceIndexAsync(string oldIndex, string newIndex, string copy, JsonObject aliases, IEnumerable<JsonObject> runAliasActions)
    {
        // The aliases of a run do not belong to the application.
        var moves = aliases.Where(a => !IsRunAlias(copy, a.Key)).Select(a =>
        {
            var add = a.Value!.DeepClone().AsObject();
            add["index"] = newIndex;
            add["alias"] = a.Key;
            return new JsonObject { ["add"] = add };
        });

        return UpdateAliasesAsync([.. runAliasActions, .. moves, RemoveIndex(oldIndex)]);
    }

    private Task UpdateAliasesAsync(IEnumerable<JsonObject> actions)
    {
        return SendAsync(HttpMethod.POST, "_aliases", new JsonObject { ["actions"] = new JsonArray(actions.ToArray()) }, CancellationToken.None);
    }

    private static JsonObject AddAlias(string index, string alias) => new() { ["add"] = new JsonObject { ["index"] = index, ["alias"] = alias, ["is_hidden"] = true } };

    private static JsonObject RemoveAlias(string index, string alias) => new() { ["remove"] = new JsonObject { ["index"] = index, ["alias"] = alias, ["must_exist"] = true } };

    private static JsonObject RemoveIndex(string index) => new() { ["remove_index"] = new JsonObject { ["index"] = index } };

    private async Task BlockWritesAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.PUT, $"{Escape(name)}/_block/write", null, cancellationToken).AnyContext();
        if (response["shards_acknowledged"]?.GetValue<bool>() is not true)
            throw new RepositoryException($"Error blocking writes to {name}: not every shard confirmed the block.");
    }

    private Task AllowWritesAsync(string name)
    {
        return SendAsync(HttpMethod.PUT, $"{Escape(name)}/_settings", new JsonObject { ["index.blocks.write"] = null }, CancellationToken.None);
    }

    private static bool IsWriteBlocked(JsonNode index) => index["settings"]!["index"]!["blocks"]?["write"]?.ToString() is "true";

    /// <summary>
    /// Waits until the target is as healthy as its source, which includes the replicas when the source has all of them.
    /// </summary>
    private async Task WaitUntilAllocatedAsync(string target, string source, ILock schemaLock, CancellationToken cancellationToken)
    {
        long lastProgress = _configuration.TimeProvider.GetTimestamp();
        string? lastRecovery = null;
        await PollAsync($"allocate {target}", schemaLock, async () =>
        {
            var health = await SendAsync(HttpMethod.GET, $"_cluster/health/{Escape(source)},{Escape(target)}?level=indices", null, cancellationToken).AnyContext();
            var targetHealth = health["indices"]![target]!;
            string status = targetHealth["status"]!.ToString();
            if (status is "green")
                return true;

            // A new index is yellow even before its primary shards start.
            bool hasPrimaries = targetHealth["active_primary_shards"]!.GetValue<int>() == targetHealth["number_of_shards"]!.GetValue<int>();
            bool isStarting = targetHealth["initializing_shards"]!.GetValue<int>() > 0;
            if (hasPrimaries && !isStarting && health["indices"]![source]!["status"]!.ToString() is "yellow")
                return true;

            // A shard that is starting can hang, so only a recovery that moves on counts as progress.
            string? recovery = isStarting ? await GetRecoveryAsync(target, cancellationToken).AnyContext() : lastRecovery;
            if (!String.Equals(recovery, lastRecovery))
            {
                lastRecovery = recovery;
                lastProgress = _configuration.TimeProvider.GetTimestamp();
            }

            if (_configuration.TimeProvider.GetElapsedTime(lastProgress) > _maxAllocationDelay)
                throw new RepositoryException($"Elasticsearch does not allocate every shard of {target}. Every document is still in {source}. Fix the cause that GET _cluster/allocation/explain shows, call POST _cluster/reroute?retry_failed=true and run this again.");

            return false;
        }, cancellationToken).AnyContext();
    }

    /// <summary>
    /// Gets how far the recovery of every shard is.
    /// </summary>
    private async Task<string> GetRecoveryAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.GET, $"{Escape(name)}/_recovery", null, cancellationToken).AnyContext();
        var shards = response[name]?["shards"]?.AsArray().Select(s => $"{s!["id"]}:{s["stage"]}:{s["index"]!["size"]!["recovered_in_bytes"]}:{s["translog"]!["recovered"]}") ?? [];
        return String.Join(',', shards.Order(StringComparer.Ordinal));
    }

    private async Task EnsureSameCountAsync(string target, string source, CancellationToken cancellationToken)
    {
        long expectedCount = await GetCountAsync(source, cancellationToken).AnyContext();
        long count = await GetCountAsync(target, cancellationToken).AnyContext();
        if (count != expectedCount)
            throw new RepositoryException($"{target} has {count} documents, but {source} has {expectedCount}. Every document is still in {source}. Find out why before you delete either of them.");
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
        var response = await SendAsync(HttpMethod.GET, Escape(name), null, cancellationToken).AnyContext();
        return response[name] ?? throw new RepositoryException($"{name} is no longer an index.");
    }

    private async Task<long> GetCountAsync(string name, CancellationToken cancellationToken)
    {
        var response = await SendAsync(HttpMethod.GET, $"{Escape(name)}/_count", null, cancellationToken).AnyContext();
        return response["count"]!.GetValue<long>();
    }

    private async Task<JsonNode> SendAsync(HttpMethod method, string path, JsonObject? body, CancellationToken cancellationToken)
    {
        var postData = body is null ? null : PostData.String(body.ToJsonString());
        var response = await _configuration.Client.Transport.RequestAsync<JsonResponse>(new EndpointPath(method, path), postData, null, null, cancellationToken).AnyContext();
        cancellationToken.ThrowIfCancellationRequested();

        var details = response.ApiCallDetails;
        var error = response.Body?["error"];
        bool isMissingShards = response.Body?["_shards"] is { } shards && (shards["failed"]!.GetValue<int>() > 0 || shards["total"]!.GetValue<int>() is 0);

        // The next request could reach a node that has not applied the change yet.
        bool isUnconfirmed = response.Body?["acknowledged"]?.GetValue<bool>() is false;
        if (details.HasSuccessfulStatusCode && response.Body is not null && !isMissingShards && !isUnconfirmed)
            return response.Body;

        string? reason = error?["reason"]?.ToString() ?? response.Body?["_shards"]?.ToJsonString() ?? details.OriginalException?.Message;
        throw new RepositoryException($"{method} {path} failed with status {details.HttpStatusCode}: {reason}", details.OriginalException);
    }

    /// <summary>
    /// Escapes a name for a request path. Elasticsearch reads the name "employees%2b" as "employees+" otherwise.
    /// </summary>
    private static string Escape(string name) => Uri.EscapeDataString(name);

    private static string GetCopyName(string name) => CopyPrefix + name;

    private static string GetCompleteAlias(string name) => $"{GetCopyName(name)}-complete";

    private static string CreateRunAlias(string copy) => $"{copy}-{Guid.NewGuid():N}";

    /// <summary>
    /// Checks the whole name, because an application can have its own aliases that start like a copy.
    /// </summary>
    private static bool IsRunAlias(string copy, string alias)
    {
        return alias.StartsWith($"{copy}-", StringComparison.Ordinal) && (String.Equals(alias, $"{copy}-complete") || Guid.TryParseExact(alias[(copy.Length + 1)..], "N", out _));
    }
}
