using System;
using System.Linq;
using BenchmarkDotNet.Running;

// BenchmarkDotNet 0.15.8 fails before the first benchmark when the host runtime is newer than .NET 10,
// because it can't build its generated project for it. Run in process there until a release supports it.
if (Environment.Version.Major > 10 && !args.Contains("--inProcess") && !args.Contains("-i"))
    args = [.. args, "--inProcess"];

BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
