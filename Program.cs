using CustomThreadPool.Tests;
using System;
using CustomThreadPool.ThreadPools;
using CustomThreadPool.Benchmarks;

namespace CustomThreadPool;

public static class Program
{
    public static void Main(string[] args)
    {
        switch (args.Length)
        {
            case 0:
                Environment.ExitCode = MillionTasksTest.Run() ? 0 : 1;
                return;
            case 1 when args[0] == "--wakeup-test":
                StealingThreadPoolWakeupTest.Run();
                return;
            case 1 when args[0] == "--autoscaling-test":
                Environment.ExitCode = AdaptiveStealingThreadPoolAutoScalingTest.Run() ? 0 : 1;
                return;
            case 1 when args[0] == "--threadpool-test":
                ThreadPoolTests.Run<StealingThreadPool>();
                return;
            case 1 when args[0] == "--benchmark":
                Environment.ExitCode = PoolComparison.Run() ? 0 : 1;
                return;
            case 2 when args[0] == "--benchmark-worker":
                Environment.ExitCode = PoolComparison.RunWorker(args[1]) ? 0 : 1;
                return;
            default:
                Console.Error.WriteLine("Usage: CustomThreadPool [--wakeup-test | --autoscaling-test | --threadpool-test | --benchmark]");
                break;
        }
    }
}
