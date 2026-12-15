using CustomThreadPool.Tests;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool;

public static class Program
{
    public static void Main()
    {
        ThreadPoolTests.Run<DotNetThreadPoolWrapper>();
        ThreadPoolTests.Run<SimpleThreadPool>();
        ThreadPoolTests.Run<StealingThreadPool>();
    }
}