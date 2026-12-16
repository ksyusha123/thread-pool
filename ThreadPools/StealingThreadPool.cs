using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using CustomThreadPool.Collections;

namespace CustomThreadPool.ThreadPools;

public class StealingThreadPool : IThreadPool
{
    private readonly ConcurrentQueue<Action> queue = new();
    private readonly Dictionary<int, WorkStealingQueue<Action>> workers;
    private int processedTasksCount;
    private readonly SemaphoreSlim availableTasks = new(0);

    public StealingThreadPool() : this(Environment.ProcessorCount)
    {
    }

    public StealingThreadPool(int threadsCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(threadsCount);

        workers = new Dictionary<int, WorkStealingQueue<Action>>();
        var threads = new Thread[threadsCount];
        for (var i = 0; i < threadsCount; i++)
        {
            var wsq = new WorkStealingQueue<Action>();
            threads[i] = new Thread(() => DoWork(wsq)) { IsBackground = true };
            workers.Add(threads[i].ManagedThreadId, wsq);
        }

        foreach (var workerThread in threads)
            workerThread.Start();
    }

    public void EnqueueAction(Action action)
    {
        if (workers.TryGetValue(Environment.CurrentManagedThreadId, out var wsq))
            wsq.LocalPush(action);
        else
            queue.Enqueue(action);

        availableTasks.Release();
    }

    public long GetTasksProcessedCount() => Volatile.Read(ref processedTasksCount);

    private void DoWork(WorkStealingQueue<Action> workQueue)
    {
        while (true)
        {
            var action = GetAction(workQueue);
            action.Invoke();
            Interlocked.Increment(ref processedTasksCount);
        }
        // ReSharper disable once FunctionNeverReturns
    }

    private Action GetAction(WorkStealingQueue<Action> workQueue)
    {
        availableTasks.Wait();

        while (true)
        {
            if (workQueue.TryLocalPop(out var action) ||
                queue.TryDequeue(out action) ||
                TryStealAction(workQueue, out action))
            {
                return action;
            }

            // A permit reserves one task, but TrySteal may fail on lock contention.
            // Retry without consuming another permit or going back to sleep.
            Thread.Yield();
        }
    }

    private bool TryStealAction(WorkStealingQueue<Action> workQueue, out Action action)
    {
        action = null;
        foreach (var worker in workers.Values)
        {
            if (worker != workQueue && worker.TrySteal(out var otherWorkerAction))
            {
                action = otherWorkerAction;
                return true;
            }
        }

        return false;
    }
}