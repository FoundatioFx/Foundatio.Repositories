# Tests from the review of [355](https://github.com/FoundatioFx/Foundatio.Repositories/pull/355) and [356](https://github.com/FoundatioFx/Foundatio.Repositories/pull/356)

Not for merging. These tests print one line per case, starting with `ZZ`, instead of asserting. Read the line to see what was stored, which events were raised and what the caller got.

The branch starts at `feature/346-patch-by-id` ([356](https://github.com/FoundatioFx/Foundatio.Repositories/pull/356)). `FaultInjectingRequestInvoker` has two more properties, `AfterLost` and `CutBody`, which the tests need.

| Test | Shows | Needs |
| --- | --- | --- |
| `ZzReindex.Refused`, `LostUpdate`, `ReadBeforeWriteAfter`, `ZzMore.Daily`, `StaleSaveAfterReindex` | Writes that hit the write block of a reindex | Merge `fix/reindex-data-loss-phase0` ([327](https://github.com/FoundatioFx/Foundatio.Repositories/pull/327)) first |
| `ZzNodes.AppliedThenRefused` | A write applied by one node and refused by the next | |
| `ZzNodes.CutBody` | An answer that ends in the middle | |
| `ZzNodes.Refusals` | Which index and cluster blocks are retried | |
| `ZzMore.CacheDown` | Events when the cache fails after a write | |
| `ZzMore.AllWhileBlocked` | `PatchAllAsync` and `RemoveAllAsync` on a blocked index | |
| `ZzMore.RealCut` | A connection that really drops, through `cutproxy.py` | `python3 review/cutproxy.py <elasticsearch port> <flag file>`, `ELASTICSEARCH_URL=http://localhost:19303` and `ZZ_FLAG=<flag file>` |

Use an Elasticsearch that holds nothing else, because the tests delete indexes. Run them with `-showliveoutput` and look for `ZZ`:

```bash
ELASTICSEARCH_URL=http://localhost:9200 dotnet tests/Foundatio.Repositories.Elasticsearch.Tests/bin/Debug/net10.0/Foundatio.Repositories.Elasticsearch.Tests.dll -method "*ZzReindex.Refused" -showliveoutput | grep "ZZ "
```

`tried-fixes.patch` holds two fixes for `ElasticRepositoryBase.cs`. The tests of [356](https://github.com/FoundatioFx/Foundatio.Repositories/pull/356) pass with both:

- A list patch writes through the alias instead of the index that the document was read from. Daily and monthly indexes would need the alias of the partition, which the patch doesn't do.
- A write that was refused after the client had already sent it to another node counts as failed and is not repeated.
