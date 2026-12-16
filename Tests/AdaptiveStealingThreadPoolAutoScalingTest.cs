using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool.Tests;

public static class AdaptiveStealingThreadPoolAutoScalingTest
{
    private static readonly TimeSpan timeout = TimeSpan.FromSeconds(15);

    public static bool Run()
    {
        return RunGrowthAndIdleShrink() && RunBusyWorkerProtection() && RunConcurrentPublishing();
    }

    private static ThreadPoolScalingOptions Options(int min = 1, int max = 3) => new()
    {
        MinThreads = min,
        MaxThreads = max,
        CheckInterval = TimeSpan.FromMilliseconds(20),
        ScaleUpDelay = TimeSpan.FromMilliseconds(120),
        IdleTimeout = TimeSpan.FromMilliseconds(300)
    };

    private static bool RunGrowthAndIdleShrink()
    {
        const int extraTasks = 1_000;
        var options = Options();
        var pool = new AdaptiveStealingThreadPool(1, options);
        var threads = new ConcurrentDictionary<int, Thread>();
        var release = new ManualResetEventSlim(false);
        var parentStarted = new ManualResetEventSlim(false);
        var childrenStarted = new CountdownEvent(2);
        var completed = new CountdownEvent(extraTasks);
        var executions = new int[extraTasks];
        var startedAt = new long[2];
        var queuedAt = 0L;

        pool.EnqueueAction(() =>
        {
            threads.TryAdd(Environment.CurrentManagedThreadId, Thread.CurrentThread);
            queuedAt = Stopwatch.GetTimestamp();
            for (var i = 0; i < 2; i++)
            {
                var id = i;
                pool.EnqueueAction(() =>
                {
                    threads.TryAdd(Environment.CurrentManagedThreadId, Thread.CurrentThread);
                    startedAt[id] = Stopwatch.GetTimestamp();
                    childrenStarted.Signal();
                    release.Wait();
                });
            }
            parentStarted.Set();
            release.Wait();
        });

        try
        {
            if (!parentStarted.Wait(timeout) || !childrenStarted.Wait(timeout))
                return Report(false, "local backlog grows pool while parent is blocked");

            Array.Sort(startedAt);
            if (pool.TargetThreadCount != 3 || threads.Count != 3 ||
                Stopwatch.GetElapsedTime(queuedAt, startedAt[0]) < options.ScaleUpDelay ||
                Stopwatch.GetElapsedTime(queuedAt, startedAt[1]) < options.ScaleUpDelay * 2)
                return Report(false, "growth adds one worker per sustained backlog delay");

            for (var i = 0; i < extraTasks; i++)
            {
                var id = i;
                pool.EnqueueAction(() =>
                {
                    if (Interlocked.Increment(ref executions[id]) == 1)
                        completed.Signal();
                });
            }

            // Sustained backlog at the maximum must not create a fourth worker.
            if (SpinWait.SpinUntil(() => pool.TargetThreadCount != 3, TimeSpan.FromMilliseconds(400)))
                return Report(false, "maximum worker limit");

            var idleAt = Stopwatch.GetTimestamp();
            release.Set();
            if (!completed.Wait(timeout) || !SpinWait.SpinUntil(
                    () => pool.GetTasksProcessedCount() == extraTasks + 3, timeout))
                return Report(false, "all queued work finishes after automatic growth");

            if (!SpinWait.SpinUntil(() => pool.TargetThreadCount < 3, timeout) ||
                Stopwatch.GetElapsedTime(idleAt) < options.IdleTimeout)
                return Report(false, "shrink waits for idle timeout");

            if (!SpinWait.SpinUntil(() => pool.TargetThreadCount == 1 &&
                    threads.Values.Count(thread => thread.IsAlive) == 1, timeout))
                return Report(false, "idle workers retire down to the minimum");

            if (SpinWait.SpinUntil(() => pool.TargetThreadCount != 1, TimeSpan.FromMilliseconds(400)))
                return Report(false, "minimum worker limit");

            // The remaining worker still wakes after the controller has removed its peers.
            pool.EnqueueAction(() => { });
            var passed = SpinWait.SpinUntil(() => pool.GetTasksProcessedCount() == extraTasks + 4, timeout) &&
                         executions.All(count => count == 1);
            return Report(passed, "gradual local-backlog growth, maximum, idle shrink, minimum and no task loss");
        }
        finally
        {
            pool.StopController();
            release.Set();
        }
    }

    private static bool RunBusyWorkerProtection()
    {
        var pool = new AdaptiveStealingThreadPool(2, Options(1, 2));
        var started = new CountdownEvent(2);
        var release = new[] { new ManualResetEventSlim(false), new ManualResetEventSlim(false) };
        var threads = new Thread[2];
        for (var i = 0; i < 2; i++)
        {
            var id = i;
            pool.EnqueueAction(() =>
            {
                threads[id] = Thread.CurrentThread;
                started.Signal();
                release[id].Wait();
            });
        }

        try
        {
            if (!started.Wait(timeout))
                return Report(false, "busy callbacks start");

            // An empty queue is not an idle pool: both callbacks are still running.
            var changed = SpinWait.SpinUntil(() => pool.TargetThreadCount != 2, TimeSpan.FromMilliseconds(700));
            release[0].Set();
            var shrunk = SpinWait.SpinUntil(() => pool.TargetThreadCount == 1, timeout);
            var retiredIdleWorker = shrunk && threads[0].Join(timeout) && threads[1].IsAlive;
            release[1].Set();
            var passed = !changed && retiredIdleWorker &&
                         SpinWait.SpinUntil(() => pool.GetTasksProcessedCount() == 2, timeout);
            return Report(passed, "empty queue preserves busy workers; only a long-idle worker retires");
        }
        finally
        {
            pool.StopController();
            release[0].Set();
            release[1].Set();
        }
    }

    private static bool RunConcurrentPublishing()
    {
        const int parents = 4_000;
        var options = new ThreadPoolScalingOptions
        {
            MinThreads = 1,
            MaxThreads = 4,
            CheckInterval = TimeSpan.FromMilliseconds(5),
            ScaleUpDelay = TimeSpan.FromMilliseconds(20),
            IdleTimeout = TimeSpan.FromMilliseconds(40)
        };
        var pool = new AdaptiveStealingThreadPool(1, options);
        var start = new ManualResetEventSlim(false);
        var completed = new CountdownEvent(parents * 2);
        var executions = new int[parents * 2];
        var producer = new Thread(() =>
        {
            start.Wait();
            for (var i = 0; i < parents; i++)
            {
                var id = i * 2;
                pool.EnqueueAction(() =>
                {
                    Record(id);
                    pool.EnqueueAction(() => Record(id + 1));
                    Thread.SpinWait(1_000);
                });
            }
        }) { IsBackground = true };
        producer.Start();

        start.Set();
        try
        {
            var passed = producer.Join(timeout) && completed.Wait(timeout) &&
                         SpinWait.SpinUntil(() => pool.GetTasksProcessedCount() == executions.Length, timeout) &&
                         executions.All(count => count == 1);
            return Report(passed, "automatic scaling with global/local publishing: 8000 tasks once");
        }
        finally
        {
            pool.StopController();
        }

        void Record(int id)
        {
            if (Interlocked.Increment(ref executions[id]) == 1)
                completed.Signal();
        }
    }

    private static bool Report(bool passed, string description)
    {
        Console.WriteLine($"{(passed ? "PASS" : "FAIL")}: {description}");
        return passed;
    }
}
