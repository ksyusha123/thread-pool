using System;
using System.Diagnostics;
using System.Threading;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool.Tests;

public static class MillionTasksTest
{
    public static bool Run()
    {
        var pool = new AdaptiveStealingThreadPool();
        try
        {
            return Run(pool);
        }
        finally
        {
            pool.StopController();
        }
    }

    private static bool Run(AdaptiveStealingThreadPool pool)
    {
        const int taskCount = 1_000_000;
        var timeout = TimeSpan.FromSeconds(30);
        var executions = new int[taskCount];
        long checksum = 0;
        var completed = new CountdownEvent(taskCount);
        var timer = Stopwatch.StartNew();

        Console.WriteLine($"AdaptiveStealingThreadPool: {taskCount:N0} tasks, " +
                          $"initial {pool.TargetThreadCount} workers, timeout {timeout.TotalSeconds}s");

        for (var i = 0; i < taskCount; i++)
        {
            var taskId = i;
            pool.EnqueueAction(() =>
            {
                // Separate counters detect both missing and duplicated task IDs.
                var execution = Interlocked.Increment(ref executions[taskId]);
                Interlocked.Add(ref checksum, taskId);

                // Signal after the work, once per ID. A duplicate must fail the
                // assertions rather than throw from CountdownEvent.Signal().
                if (execution == 1)
                    completed.Signal();
            });
        }

        var enqueueMs = timer.ElapsedMilliseconds;
        var remaining = timeout - timer.Elapsed;
        var finished = completed.Wait(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);

        // The pool increments its own counter after the callback returns.
        var accounted = finished && SpinWait.SpinUntil(
            () => pool.GetTasksProcessedCount() >= taskCount, TimeSpan.FromSeconds(5));

        timer.Stop();
        var missing = 0;
        var duplicated = 0;
        for (var i = 0; i < executions.Length; i++)
        {
            var count = Volatile.Read(ref executions[i]);
            if (count == 0)
                missing++;
            else if (count > 1)
                duplicated++;
        }

        var actualChecksum = Interlocked.Read(ref checksum);
        var expectedChecksum = (long)taskCount * (taskCount - 1) / 2;
        var processed = pool.GetTasksProcessedCount();
        var passed = finished && accounted && missing == 0 && duplicated == 0 &&
                     actualChecksum == expectedChecksum && processed == taskCount;

        Console.WriteLine($"{(passed ? "PASS" : "FAIL")}: " +
                          $"completed={finished}, processed={processed}, " +
                          $"missing={missing}, duplicated IDs={duplicated}");
        Console.WriteLine($"Checksum: {actualChecksum}, expected: {expectedChecksum}");
        Console.WriteLine($"Elapsed: {timer.ElapsedMilliseconds} ms; enqueue: {enqueueMs} ms");

        // On timeout callbacks may still signal. Keep the event alive for them.
        // This standalone test exits the process; the current pool has no shutdown API.
        if (finished)
            completed.Dispose();

        return passed;
    }
}
