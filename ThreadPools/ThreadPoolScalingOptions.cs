using System;

namespace CustomThreadPool.ThreadPools;

/// <summary>Limits and timing for the automatic worker controller.</summary>
public sealed class ThreadPoolScalingOptions
{
    public int MinThreads { get; init; } = 1;
    public int MaxThreads { get; init; } = Environment.ProcessorCount;
    public TimeSpan CheckInterval { get; init; } = TimeSpan.FromMilliseconds(250);
    public TimeSpan ScaleUpDelay { get; init; } = TimeSpan.FromSeconds(1);
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(30);

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MinThreads);
        if (MaxThreads < MinThreads)
            throw new ArgumentOutOfRangeException(nameof(MaxThreads));
        // Timer uses whole milliseconds, and does not support arbitrarily large intervals.
        if (CheckInterval.TotalMilliseconds is < 1 or > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(nameof(CheckInterval));
        if (ScaleUpDelay <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ScaleUpDelay));
        if (IdleTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(IdleTimeout));
    }
}
