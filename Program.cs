using CustomThreadPool.Tests;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool;

public static class Program
{
    public static int Main(string[] args)
    {
        if (args.Length == 1 && args[0] == "--million-tasks")
            return MillionTasksTest.Run() ? 0 : 1;

        ThreadPoolTests.Run<DotNetThreadPoolWrapper>();
        ThreadPoolTests.Run<SimpleThreadPool>();
        ThreadPoolTests.Run<StealingThreadPool>();
        return 0;
    }
}
