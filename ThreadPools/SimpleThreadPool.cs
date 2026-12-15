using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace CustomThreadPool.ThreadPools;

public class SimpleThreadPool : IThreadPool
{
    private readonly Queue<Action> queue = new Queue<Action>();
    private long processedTasksCount;

    public SimpleThreadPool()
    {
        StartBckThreads(DoWork, Environment.ProcessorCount);
    }

    public void EnqueueAction(Action action)
    {
        lock (queue)
        {
            queue.Enqueue(action);
            Monitor.Pulse(queue);
        }
    }

    public long GetTasksProcessedCount() => processedTasksCount;

    private void DoWork()
    {
        while (true)
        {
            Action action;
            lock (queue)
            {
                if (!queue.Any())
                    Monitor.Wait(queue);

                queue.TryDequeue(out action);
            }

            action?.Invoke();
            Interlocked.Increment(ref processedTasksCount);
        }
        // ReSharper disable once FunctionNeverReturns
    }

    // ReSharper disable once UnusedMethodReturnValue.Local
    private static Thread[] StartBckThreads(Action action, int count)
    {
        return Enumerable.Range(0, count).Select(_ => StartBckThread(action)).ToArray();
    }

    private static Thread StartBckThread(Action action)
    {
        var thread = new Thread(() => action())
        {
            IsBackground = true
        };

        thread.Start();

        return thread;
    }
}