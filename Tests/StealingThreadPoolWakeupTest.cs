using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool.Tests;

public static class StealingThreadPoolWakeupTest
{
    private static readonly TimeSpan timeout = TimeSpan.FromSeconds(5);

    public static bool Run()
    {
        return RunCycles(1) && RunCycles(4) && RunTransitionRace() &&
               RunConcurrentPublishers();
    }

    private static bool RunConcurrentPublishers()
    {
        const int producerCount = 4;
        const int tasksPerProducer = 5_000;
        const int taskCount = producerCount * tasksPerProducer;
        var pool = new StealingThreadPool(4);
        var start = new ManualResetEventSlim(false);
        var completed = new CountdownEvent(taskCount);
        var executions = new int[taskCount];
        var producers = new Thread[producerCount];
        for (var i = 0; i < producerCount; i++)
        {
            var producerId = i;
            producers[i] = new Thread(() =>
            {
                start.Wait();
                for (var j = 0; j < tasksPerProducer; j++)
                {
                    var taskId = producerId * tasksPerProducer + j;
                    pool.EnqueueAction(() =>
                    {
                        if (Interlocked.Increment(ref executions[taskId]) == 1)
                            completed.Signal();
                    });
                    if (j % 8 == 0)
                        Thread.Yield();
                }
            }) { IsBackground = true };
            producers[i].Start();
        }

        start.Set();
        foreach (var producer in producers)
        {
            if (!producer.Join(timeout))
            {
                Console.WriteLine("FAIL: concurrent publisher did not finish");
                return false;
            }
        }

        var finished = completed.Wait(timeout);
        var accounted = finished && SpinWait.SpinUntil(
            () => pool.GetTasksProcessedCount() == taskCount, timeout);
        var passed = accounted && executions.All(count => count == 1);
        if (accounted)
        {
            start.Dispose();
            completed.Dispose();
        }

        Console.WriteLine($"{(passed ? "PASS" : "FAIL")}: {producerCount} concurrent publishers, " +
                          $"{taskCount} tasks, no missing/duplicated IDs");
        return passed;
    }

    private static bool RunTransitionRace()
    {
        const int taskCount = 5_000;
        var pool = new StealingThreadPool(1);
        var executions = new int[taskCount];
        var completed = new AutoResetEvent(false);
        for (var i = 0; i < taskCount; i++)
        {
            var id = i;
            if (i % 3 == 0)
                Thread.Yield();
            pool.EnqueueAction(() =>
            {
                Interlocked.Increment(ref executions[id]);
                // The next enqueue races with this callback returning and the
                // worker moving through its last queue check into the idle wait.
                completed.Set();
            });
            if (!completed.WaitOne(timeout))
            {
                Console.WriteLine($"FAIL: transition race, task {id}");
                return false;
            }
        }

        var accounted = SpinWait.SpinUntil(() => pool.GetTasksProcessedCount() == taskCount, timeout);
        var passed = accounted && executions.All(count => count == 1);
        if (accounted)
            completed.Dispose();
        Console.WriteLine($"{(passed ? "PASS" : "FAIL")}: {taskCount} enqueues racing with worker idle transitions");
        return passed;
    }

    private static bool RunCycles(int workerCount)
    {
        const int cycles = 50;
        var pool = new StealingThreadPool(workerCount);
        var threads = new ConcurrentDictionary<int, Thread>();
        var executions = new int[cycles * (workerCount + 1)];
        var submitted = 0;

        for (var cycle = 0; cycle < cycles; cycle++)
        {
            // Hold one task on each worker until all workers have woken up.
            if (!RunBatch(workerCount) || !RunBatch(1))
            {
                Console.WriteLine($"FAIL: {workerCount} workers, wakeup cycle {cycle + 1}");
                return false;
            }
        }

        if (threads.Count != workerCount || executions.Any(count => count != 1))
        {
            Console.WriteLine($"FAIL: wrong worker count or missing/duplicated task IDs");
            return false;
        }

        // While the parent is held on one worker, the other workers must wake
        // and steal its locally enqueued children, without an external enqueue.
        if (workerCount > 1 && !RunLocalQueueBatch(pool, threads, submitted, workerCount))
            return false;

        Console.WriteLine($"PASS: {workerCount} workers, {cycles} cycles, " +
                          "all workers block again after each batch; task IDs executed once");
        return true;

        bool RunBatch(int count)
        {
            var started = new CountdownEvent(count);
            var release = new ManualResetEventSlim(false);
            for (var i = 0; i < count; i++)
            {
                var id = submitted++;
                pool.EnqueueAction(() =>
                {
                    threads.TryAdd(Thread.CurrentThread.ManagedThreadId, Thread.CurrentThread);
                    if (Interlocked.Increment(ref executions[id]) == 1)
                        started.Signal();
                    release.Wait();
                });
            }

            var allStarted = started.Wait(timeout);
            release.Set();
            var idle = WaitUntilIdle(pool, threads, submitted);
            // On failure background callbacks may still reference these events.
            if (idle)
            {
                started.Dispose();
                release.Dispose();
            }

            return allStarted && idle;
        }
    }

    private static bool RunLocalQueueBatch(StealingThreadPool pool,
        ConcurrentDictionary<int, Thread> threads, int previousTasks, int workerCount)
    {
        var childrenStarted = new CountdownEvent(workerCount - 1);
        var release = new ManualResetEventSlim(false);
        var executions = new int[workerCount - 1];
        pool.EnqueueAction(() =>
        {
            for (var i = 0; i < executions.Length; i++)
            {
                var id = i;
                pool.EnqueueAction(() =>
                {
                    if (Interlocked.Increment(ref executions[id]) == 1)
                        childrenStarted.Signal();
                    release.Wait();
                });
            }

            release.Wait();
        });

        var allStarted = childrenStarted.Wait(timeout);
        release.Set();
        var idle = WaitUntilIdle(pool, threads, previousTasks + workerCount);
        if (idle)
        {
            childrenStarted.Dispose();
            release.Dispose();
        }

        var passed = allStarted && idle && executions.All(count => count == 1);
        Console.WriteLine($"{(passed ? "PASS" : "FAIL")}: local enqueue wakes " +
                          $"{workerCount - 1} stealing workers while parent is blocked");
        return passed;
    }

    private static bool WaitUntilIdle(StealingThreadPool pool,
        ConcurrentDictionary<int, Thread> threads, int expectedTasks)
    {
        // Once all callbacks returned, WaitSleepJoin can only come from the
        // pool's idle wait: test callbacks no longer hold workers on their gates.
        return SpinWait.SpinUntil(() =>
            pool.GetTasksProcessedCount() == expectedTasks &&
            threads.Values.All(thread =>
                (thread.ThreadState & ThreadState.WaitSleepJoin) != 0), timeout);
    }
}
