using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool.Benchmarks;

public static class PoolComparison
{
    private const int repetitions = 10;
    private const int cpuTasksPerProcessor = 1_200;
    private const int blockingTasksPerProcessor = 320;
    private static readonly string[] modes = ["fixed", "automatic", "dotnet"];
    private static readonly string[] workloads = ["cpu", "blocking"];

    public static bool Run()
    {
        try
        {
            var processors = Environment.ProcessorCount;
            var iterations = CalibrateCpuWork();
            var samples = new Sample[workloads.Length * modes.Length * repetitions];
            var index = 0;
            ThreadPool.GetMinThreads(out var minWorkers, out _);
            ThreadPool.GetMaxThreads(out var maxWorkers, out _);
            Console.WriteLine($"{RuntimeInformation.FrameworkDescription}; {RuntimeInformation.OSDescription}");
            Console.WriteLine($"Processors: {processors}; fixed/initial: {processors}; auto max: {processors * 4}");
            Console.WriteLine($"Auto: check 250 ms, grow delay 1000 ms, idle 30000 ms; .NET min/max: {minWorkers}/{maxWorkers}");
            Console.WriteLine($"CPU: {processors * cpuTasksPerProcessor} tasks x {iterations} iterations (~5 ms calibrated single-thread work)");
            Console.WriteLine($"Blocking: {processors * blockingTasksPerProcessor} tasks x Thread.Sleep(50 ms); {repetitions} fresh-process repetitions");

            foreach (var workload in workloads)
            {
                for (var round = 0; round < repetitions; round++)
                {
                    // Rotate order to distribute changes in background machine load.
                    for (var m = 0; m < modes.Length; m++)
                    {
                        var mode = modes[(m + round) % modes.Length];
                        var configuration = new Configuration(workload, mode, round + 1, processors,
                            processors * 4, workload == "cpu" ? processors * cpuTasksPerProcessor : processors * blockingTasksPerProcessor, iterations, 50);
                        var sample = RunIsolated(configuration);
                        samples[index++] = sample;
                        Console.WriteLine($"{workload,-8} {mode,-10} #{round + 1}: {sample.ElapsedMs,9:F1} ms; " +
                            $"{sample.TasksPerSecond,9:F0} tasks/s; peak busy {sample.PeakBusyWorkers}; " +
                            $"peak {(mode == "dotnet" ? "runtime workers" : "target")} {sample.PeakThreadCount}");
                    }
                }
            }

            foreach (var workload in workloads)
            {
                if (samples.Where(s => s.Configuration.Workload == workload).Select(s => s.Checksum).Distinct().Count() != 1)
                    throw new InvalidOperationException($"Work checksum mismatch: {workload}");
            }

            Console.WriteLine($"\nMedian of {repetitions} runs (min..max); CPU = process CPU time, not elapsed time:");
            foreach (var workload in workloads)
            {
                var baseline = Median(samples.Where(s => s.Configuration.Workload == workload &&
                    s.Configuration.Mode == "fixed").Select(s => s.ElapsedMs));
                foreach (var mode in modes)
                {
                    var group = samples.Where(s => s.Configuration.Workload == workload && s.Configuration.Mode == mode).ToArray();
                    var median = Median(group.Select(s => s.ElapsedMs));
                    Console.WriteLine($"{workload,-8} {mode,-10}: {median,9:F1} ms " +
                        $"({group.Min(s => s.ElapsedMs):F1}..{group.Max(s => s.ElapsedMs):F1}), " +
                        $"{group[0].Configuration.TaskCount / (median / 1000):F0} tasks/s, " +
                        $"speedup vs fixed {baseline / median:F2}x, CPU {Median(group.Select(s => s.CpuMs)):F1} ms");
                }

                foreach (var pair in new[] { (Mode: "automatic", Baseline: "fixed"),
                             (Mode: "dotnet", Baseline: "fixed"), (Mode: "automatic", Baseline: "dotnet") })
                {
                    var ratios = Enumerable.Range(1, repetitions).Select(round =>
                    {
                        var current = samples.Single(s => s.Configuration.Workload == workload &&
                            s.Configuration.Mode == pair.Mode && s.Configuration.Repetition == round);
                        var reference = samples.Single(s => s.Configuration.Workload == workload &&
                            s.Configuration.Mode == pair.Baseline && s.Configuration.Repetition == round);
                        return reference.ElapsedMs / current.ElapsedMs;
                    }).ToArray();
                    Console.WriteLine($"{workload}: {pair.Mode} vs {pair.Baseline}: " +
                        $"faster in {ratios.Count(ratio => ratio > 1)}/{repetitions} rounds, " +
                        $"median paired speedup {Median(ratios):F3}x");
                }
            }

            var report = new
            {
                RecordedAtUtc = DateTimeOffset.UtcNow,
                Runtime = RuntimeInformation.FrameworkDescription,
                OS = RuntimeInformation.OSDescription,
                Architecture = RuntimeInformation.ProcessArchitecture.ToString(),
                ProcessorCount = processors,
#if DEBUG
                Build = "Debug",
#else
                Build = "Release",
#endif
                Repetitions = repetitions,
                Implementations = new { Fixed = nameof(StealingThreadPool), Automatic = nameof(AdaptiveStealingThreadPool) },
                DotNetLimits = new { MinWorkers = minWorkers, MaxWorkers = maxWorkers },
                AutoScaling = new { MinThreads = processors, MaxThreads = processors * 4,
                    CheckIntervalMs = 250, ScaleUpDelayMs = 1000, IdleTimeoutMs = 30000 },
                Method = "Sequential fresh processes; short scheduler/JIT warmup; adaptation included; pool construction excluded; no .NET thread limits changed.",
                Samples = samples
            };
            var path = Path.GetFullPath(Path.Combine("Benchmarks", "results.json"));
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllText(path, JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));
            Console.WriteLine($"Raw results: {path}");
            return true;
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine(exception);
            return false;
        }
    }

    private static Sample RunIsolated(Configuration configuration)
    {
        var start = new ProcessStartInfo(Environment.ProcessPath!)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        if (Path.GetFileNameWithoutExtension(Environment.ProcessPath).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
            start.ArgumentList.Add(typeof(PoolComparison).Assembly.Location);
        start.ArgumentList.Add("--benchmark-worker");
        start.ArgumentList.Add(JsonSerializer.Serialize(configuration));
        using var child = Process.Start(start)!;
        var output = child.StandardOutput.ReadToEndAsync();
        var error = child.StandardError.ReadToEndAsync();
        if (!child.WaitForExit(120_000))
        {
            child.Kill(entireProcessTree: true);
            child.WaitForExit();
            throw new TimeoutException($"Benchmark timed out: {configuration.Workload}/{configuration.Mode}");
        }
        if (child.ExitCode != 0)
            throw new InvalidOperationException($"Benchmark failed: {error.GetAwaiter().GetResult()}");
        return JsonSerializer.Deserialize<Sample>(output.GetAwaiter().GetResult())!;
    }

    public static bool RunWorker(string json)
    {
        try
        {
            var configuration = JsonSerializer.Deserialize<Configuration>(json)!;
            var sample = Measure(configuration);
            Console.WriteLine(JsonSerializer.Serialize(sample));
            return true;
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine(exception);
            return false;
        }
    }

    private static Sample Measure(Configuration configuration)
    {
        IThreadPool pool = configuration.Mode switch
        {
            "fixed" => new StealingThreadPool(configuration.InitialThreads),
            "automatic" => new AdaptiveStealingThreadPool(configuration.InitialThreads, new ThreadPoolScalingOptions
            {
                MinThreads = configuration.InitialThreads,
                MaxThreads = configuration.MaxThreads
            }),
            "dotnet" => new DotNetThreadPoolWrapper(),
            _ => throw new ArgumentException("Unknown pool mode")
        };
        var custom = pool as AdaptiveStealingThreadPool;
        int GetThreadCount() => custom?.TargetThreadCount ??
            (configuration.Mode == "fixed" ? configuration.InitialThreads : ThreadPool.ThreadCount);
        try
        {
            // JIT the actual arithmetic and exercise scheduling without a full adaptive-load warmup.
            for (var i = 0; i < 32; i++)
                CpuWork(10_000, (ulong)i + 1);
            var warmupCount = configuration.InitialThreads * 4;
            for (var i = 0; i < warmupCount; i++)
                pool.EnqueueAction(() => { });
            if (!SpinWait.SpinUntil(() => pool.GetTasksProcessedCount() == warmupCount, TimeSpan.FromSeconds(30)))
                throw new TimeoutException("Warmup timed out");

            var results = new ulong[configuration.TaskCount];
            using var completed = new CountdownEvent(configuration.TaskCount);
            using var stopMonitor = new ManualResetEventSlim(false);
            var participatingThreads = new ConcurrentDictionary<int, byte>();
            var busy = 0;
            var peakBusy = 0;
            var peakThreadCount = GetThreadCount();
            var monitor = new Thread(() =>
            {
                while (!stopMonitor.Wait(10))
                    SetMaximum(ref peakThreadCount, GetThreadCount());
            }) { IsBackground = true };
            monitor.Start();
            using var process = Process.GetCurrentProcess();
            var cpuStart = process.TotalProcessorTime;
            var timer = Stopwatch.StartNew();
            for (var i = 0; i < configuration.TaskCount; i++)
            {
                var id = i;
                pool.EnqueueAction(() =>
                {
                    participatingThreads.TryAdd(Environment.CurrentManagedThreadId, 0);
                    SetMaximum(ref peakBusy, Interlocked.Increment(ref busy));
                    if (configuration.Workload == "cpu")
                        results[id] = CpuWork(configuration.CpuIterations, (ulong)id + 1);
                    else
                    {
                        Thread.Sleep(configuration.SleepMs);
                        results[id] = (ulong)id + 1;
                    }
                    Interlocked.Decrement(ref busy);
                    completed.Signal(); // Signal after the measured work, including blocking waits.
                });
            }
            var enqueueMs = timer.Elapsed.TotalMilliseconds;
            try
            {
                if (!completed.Wait(TimeSpan.FromSeconds(90)) || !SpinWait.SpinUntil(
                        () => pool.GetTasksProcessedCount() == warmupCount + configuration.TaskCount, TimeSpan.FromSeconds(5)))
                    throw new TimeoutException("Workload timed out");
                timer.Stop();
                var cpuMs = (process.TotalProcessorTime - cpuStart).TotalMilliseconds;
                SetMaximum(ref peakThreadCount, GetThreadCount());
                ulong checksum = 0;
                foreach (var result in results)
                    checksum = unchecked(checksum + result);
                return new Sample(configuration, timer.Elapsed.TotalMilliseconds, enqueueMs, cpuMs,
                    configuration.TaskCount / timer.Elapsed.TotalSeconds, peakBusy, peakThreadCount,
                    participatingThreads.Count, checksum);
            }
            finally
            {
                stopMonitor.Set();
                monitor.Join();
            }
        }
        finally
        {
            custom?.StopController();
        }
    }

    private static int CalibrateCpuWork()
    {
        CpuWork(100_000, 1);
        var iterations = 100_000;
        while (true)
        {
            var timer = Stopwatch.StartNew();
            CpuWork(iterations, 1);
            timer.Stop();
            if (timer.Elapsed.TotalMilliseconds >= 20)
                return Math.Max(1_000, (int)(iterations * 5.0 / timer.Elapsed.TotalMilliseconds));
            iterations = checked(iterations * 2);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining | MethodImplOptions.AggressiveOptimization)]
    private static ulong CpuWork(int iterations, ulong value)
    {
        for (var i = 0; i < iterations; i++)
            value = unchecked((value ^ (value >> 13)) * 2862933555777941757UL + 3037000493UL);
        return value;
    }

    private static void SetMaximum(ref int maximum, int value)
    {
        var current = Volatile.Read(ref maximum);
        while (value > current)
        {
            var observed = Interlocked.CompareExchange(ref maximum, value, current);
            if (observed == current)
                return;
            current = observed;
        }
    }

    private static double Median(System.Collections.Generic.IEnumerable<double> values)
    {
        var sorted = values.Order().ToArray();
        if (sorted.Length == 0)
            throw new ArgumentException("Cannot compute the median of an empty sequence", nameof(values));
        var middle = sorted.Length / 2;
        return sorted.Length % 2 == 0 ? (sorted[middle - 1] + sorted[middle]) / 2 : sorted[middle];
    }

    public sealed record Configuration(string Workload, string Mode, int Repetition, int InitialThreads,
        int MaxThreads, int TaskCount, int CpuIterations, int SleepMs);

    public sealed record Sample(Configuration Configuration, double ElapsedMs, double EnqueueMs, double CpuMs,
        double TasksPerSecond, int PeakBusyWorkers, int PeakThreadCount, int ParticipatingThreads, ulong Checksum);
}
