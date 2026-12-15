using System;

namespace CustomThreadPool.ThreadPools;

public interface IThreadPool
{
    void EnqueueAction(Action action);
    long GetTasksProcessedCount();
}