using CustomThreadPool.Tests;
using System;
using CustomThreadPool.ThreadPools;

namespace CustomThreadPool;

public static class Program
{
    public static void Main(string[] args)
    {
        switch (args.Length)
        {
            case 0:
                MillionTasksTest.Run();
                return;
            case 1 when args[0] == "--wakeup-test":
                StealingThreadPoolWakeupTest.Run();
                return;
            case 1 when args[0] == "--threadpool-test":
                ThreadPoolTests.Run<StealingThreadPool>();
                return;
            default:
                Console.Error.WriteLine("Usage: CustomThreadPool [--wakeup-test | --threadpool-test]");
                break;
        }
    }
}
