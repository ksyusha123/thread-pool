using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using CustomThreadPool.Collections;

namespace CustomThreadPool.ThreadPools;

/// <summary>A work-stealing pool that automatically adjusts its worker count.</summary>
public class AdaptiveStealingThreadPool : IThreadPool
{
    private readonly ConcurrentQueue<Action> queue = new();
    private readonly ConcurrentDictionary<int, Worker> workers = new();
    private readonly Lock resizeLock = new();
    private readonly List<Worker> activeWorkers = [];
    private int targetThreadCount;
    private long processedTasksCount;
    private long pendingTasksCount;
    private ScalingState scaling;
    private readonly SemaphoreSlim availableTasks = new(0);

    /// <summary>Starts with ProcessorCount workers and enables automatic scaling with default limits.</summary>
    public AdaptiveStealingThreadPool() : this(Environment.ProcessorCount, new ThreadPoolScalingOptions())
    {
    }

    public AdaptiveStealingThreadPool(int threadsCount, ThreadPoolScalingOptions scalingOptions)
    {
        ArgumentNullException.ThrowIfNull(scalingOptions);
        scalingOptions.Validate();
        if (threadsCount < scalingOptions.MinThreads || threadsCount > scalingOptions.MaxThreads)
            throw new ArgumentOutOfRangeException(nameof(threadsCount));

        lock (resizeLock)
        {
            var state = new ScalingState(scalingOptions);
            scaling = state;
            ChangeTargetThreadCount(threadsCount);
            state.Timer = new Timer(_ => AdjustThreadCount(state), null,
                scalingOptions.CheckInterval, scalingOptions.CheckInterval);
        }
    }

    /// <summary>The requested number of workers, excluding workers retiring after their current task.</summary>
    public int TargetThreadCount => Volatile.Read(ref targetThreadCount);

    // Standalone tests and benchmark processes release their timer after completing all work.
    internal void StopController()
    {
        lock (resizeLock)
        {
            scaling?.Timer.Dispose();
            scaling = null;
        }
    }

    private void ChangeTargetThreadCount(int threadsCount)
    {
        while (activeWorkers.Count < threadsCount)
        {
            var worker = new Worker();
            worker.Thread = new Thread(() => DoWork(worker)) { IsBackground = true };
            workers.TryAdd(worker.Thread.ManagedThreadId, worker);
            activeWorkers.Add(worker);
            worker.Thread.Start();
        }

        Volatile.Write(ref targetThreadCount, threadsCount);
    }

    private void RetireWorker(int index)
    {
        var worker = activeWorkers[index];
        activeWorkers.RemoveAt(index);
        worker.Retirement.Cancel();
    }

    private void AdjustThreadCount(ScalingState state)
    {
        lock (resizeLock)
        {
            if (scaling != state)
                return;

            var now = Stopwatch.GetTimestamp();
            var saturated = Volatile.Read(ref pendingTasksCount) > 0;
            foreach (var worker in activeWorkers)
                saturated &= Volatile.Read(ref worker.IdleSince) == 0;

            if (saturated && activeWorkers.Count < state.Options.MaxThreads)
            {
                if (state.BacklogSince == 0)
                    state.BacklogSince = now;
                else if (Stopwatch.GetElapsedTime(state.BacklogSince, now) >= state.Options.ScaleUpDelay)
                {
                    ChangeTargetThreadCount(activeWorkers.Count + 1);
                    state.BacklogSince = 0;
                }

                return;
            }

            state.BacklogSince = 0;
            if (Volatile.Read(ref pendingTasksCount) != 0 || activeWorkers.Count <= state.Options.MinThreads)
                return;

            for (var i = activeWorkers.Count - 1; i >= 0; i--)
            {
                var idleSince = Volatile.Read(ref activeWorkers[i].IdleSince);
                if (idleSince != 0 && Stopwatch.GetElapsedTime(idleSince, now) >= state.Options.IdleTimeout)
                {
                    RetireWorker(i);
                    Volatile.Write(ref targetThreadCount, activeWorkers.Count);
                    return;
                }
            }
        }
    }

    public void EnqueueAction(Action action)
    {
        ArgumentNullException.ThrowIfNull(action);
        Interlocked.Increment(ref pendingTasksCount);

        if (workers.TryGetValue(Environment.CurrentManagedThreadId, out var worker))
            worker.Queue.LocalPush(action);
        else
            queue.Enqueue(action);

        availableTasks.Release();
    }

    public long GetTasksProcessedCount() => Volatile.Read(ref processedTasksCount);

    private void DoWork(Worker worker)
    {
        try
        {
            while (TryGetAction(worker, out var action))
            {
                action.Invoke();
                Interlocked.Increment(ref processedTasksCount);
                Volatile.Write(ref worker.IdleSince, Stopwatch.GetTimestamp());
            }
        }
        finally
        {
            while (worker.Queue.TryLocalPop(out var action))
                queue.Enqueue(action);

            lock (resizeLock)
            {
                workers.TryRemove(worker.Thread.ManagedThreadId, out _);
                activeWorkers.Remove(worker);
                worker.Retirement.Dispose();
            }
        }
    }

    private bool TryGetAction(Worker worker, out Action action)
    {
        action = null;
        var retirement = worker.Retirement.Token;
        try
        {
            availableTasks.Wait(retirement);
        }
        catch (OperationCanceledException) when (retirement.IsCancellationRequested)
        {
            return false;
        }

        while (true)
        {
            if (retirement.IsCancellationRequested)
            {
                availableTasks.Release();
                return false;
            }

            if (worker.Queue.TryLocalPop(out action) ||
                queue.TryDequeue(out action) ||
                TryStealAction(worker.Queue, out action))
            {
                Volatile.Write(ref worker.IdleSince, 0);
                Interlocked.Decrement(ref pendingTasksCount);
                return true;
            }

            Thread.Yield();
        }
    }

    private bool TryStealAction(WorkStealingQueue<Action> workQueue, out Action action)
    {
        action = null;
        foreach (var entry in workers)
        {
            var worker = entry.Value;
            if (worker.Queue != workQueue && worker.Queue.TrySteal(out var otherWorkerAction))
            {
                action = otherWorkerAction;
                return true;
            }
        }

        return false;
    }

    private sealed class Worker
    {
        public readonly WorkStealingQueue<Action> Queue = new();
        public readonly CancellationTokenSource Retirement = new();
        public Thread Thread;
        public long IdleSince = Stopwatch.GetTimestamp();
    }

    private sealed class ScalingState(ThreadPoolScalingOptions options)
    {
        public readonly ThreadPoolScalingOptions Options = options;
        public Timer Timer;
        public long BacklogSince;
    }
}