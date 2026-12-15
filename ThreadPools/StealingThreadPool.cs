using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using CustomThreadPool.Collections;

namespace CustomThreadPool.ThreadPools;

public class StealingThreadPool : IThreadPool
{
    private readonly int threadsCount = Environment.ProcessorCount;
    private readonly ConcurrentQueue<Action> queue = new ConcurrentQueue<Action>();
    private readonly Dictionary<int, WorkStealingQueue<Action>> workers;
    private int processedTasksCount;
    private int waitingThreadsCount;

    public StealingThreadPool()
    {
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
        if (workers.TryGetValue(Thread.CurrentThread.ManagedThreadId, out var wsq))
            wsq.LocalPush(action);
        else
        {
            queue.Enqueue(action);
            UnlockOneWorker();
        }
    }

    public long GetTasksProcessedCount() => processedTasksCount;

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
        if (workQueue.TryLocalPop(out var action))
        {
            return action;
        }

        while (true)
        {
            if (queue.TryDequeue(out action))
            {
                return action;
            }

            if (TryStealAction(workQueue, out action))
            {
                return action;
            }

            SleepUntilNewAction();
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

    private void SleepUntilNewAction()
    {
        lock (queue)
        {
            waitingThreadsCount++;
            try
            {
                Monitor.Wait(queue);
            }
            finally
            {
                waitingThreadsCount--;
            }
        }
    }

    private void UnlockOneWorker()
    {
        if (waitingThreadsCount > 0)
        {
            lock (queue)
            {
                Monitor.Pulse(queue);
            }
        }
    }
}