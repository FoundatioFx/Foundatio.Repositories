# Benchmarks

[BenchmarkDotNet](https://benchmarkdotnet.org) benchmarks for Foundatio.Repositories. A pull request that claims a performance win quotes its numbers from this project.

## Run one benchmark

From the repository root:

```bash
dotnet run -c Release -f net11.0 --project benchmarks/Foundatio.Repositories.Benchmarks -- --filter '*EmptyCollectionModifier*'
```

- `-f` is the runtime to measure: `net10.0` or `net11.0`. It has to be installed.
- On .NET 11 the benchmarks run inside the host process, and the header of the table says `Toolchain=InProcessEmitToolchain`. BenchmarkDotNet 0.15.8 can't build its generated project for .NET 11, so `Program.cs` adds `--inProcess` there. On .NET 10 each benchmark runs in a process of its own. Compare only runs that used the same runtime and toolchain.
- `--filter` is a glob on `Namespace.Class.Method`. `--list flat` prints every name; without a filter the program asks.
- In process, every case of a run shares one process and what its JIT has learned from the cases before. `SequenceOfString` with 0 items reads 45 ns when the whole class runs and 40 ns when it runs alone. Before you trust a difference of a few nanoseconds, run that case alone with a narrower `--filter`, on both sides.
- The result table is printed at the end and written to `BenchmarkDotNet.Artifacts/results/` (ignored by git) as Markdown, ready to paste.
- `--job short` gives a rough answer in a fraction of the time. Numbers in a pull request come from the default job.

CI builds this project with the solution and never runs it.

## Read the result

| Column | Meaning |
|---|---|
| `Mean` | Average time of one call of the benchmark method. |
| `Error` | Half of the 99.9% confidence interval of the mean. Two means differ only if `Mean ± Error` of one doesn't overlap the other. If they overlap, the difference is within noise. |
| `Allocated` | Managed bytes allocated by one call. It is counted, not sampled, so it is the same on every run with the same runtime. A difference of 8 B is real. `-` means nothing was allocated. |
| `Gen0` | Garbage collections per 1,000 calls. It follows from `Allocated`. |

Time depends on the machine and on what else runs on it. Allocated bytes don't, so prefer them when both tell the story.

## Rule for a performance pull request

1. The benchmark is on `main` before the change is, so "before" is measured on `main` as it is. If it is missing, add it in a pull request of its own first.
2. Run the same command on `main` and on the branch, on the same machine, one right after the other.
3. Put both tables in the description, with the header lines BenchmarkDotNet prints above them (machine, runtime, job).
4. Report `Mean`, `Error` and `Allocated` for every row. Where the intervals overlap, say "within noise".
5. A performance pull request changes no behavior and no output. A test shows that.

## Add a benchmark

- One class per subject, with `[MemoryDiagnoser]`.
- Prefer a benchmark that needs no Elasticsearch. It is repeatable and runs anywhere.
- A benchmark that needs Elasticsearch calls `TestCluster.EnsureTestClusterAsync(client)` in `[GlobalSetup]` before its first request. It throws unless the server was started with `cluster.name=foundatio-repositories-tests`, so a benchmark can't write to any other cluster. Such a benchmark creates an index with a unique name, deletes only that index, and counts requests as well as time.

## Why `Directory.Build.rsp`

A project that is built outside the solution gets the Foundatio source of sibling checkouts in place of the Foundatio packages. That is what `build/common.props` does, and `dotnet run --project` and the project BenchmarkDotNet generates are both built outside the solution. The two properties in `Directory.Build.rsp` turn that off for every build below this folder. Without them a run would measure whatever is checked out next to this repository, and wouldn't build where nothing is.
