using Aggregator.Ingest;
using Aggregator.Monitoring;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aggregator.Tests;

public sealed class SourceRunnerTests
{
    // 2ms initial/max with a fixed 0.5 jitter yields a 1ms delay, which is long
    // enough to truncate to a real (non-zero) Task.Delay and let the runner yield.
    private static readonly BackoffOptions FastBackoff = new()
    {
        InitialDelay = TimeSpan.FromMilliseconds(2),
        MaxDelay = TimeSpan.FromMilliseconds(2),
    };

    private sealed class FixedRandom : Random
    {
        public override double NextDouble() => 0.5;
    }

    [Fact]
    public async Task RunAsync_ReconnectsNThenRunsSession()
    {
        const int failures = 3;
        var metrics = new SourceMetrics("src");
        var attempts = 0;
        long reconnectsAtSuccess = -1;
        var success = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Func<CancellationToken, Task> session = _ =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt <= failures)
            {
                throw new InvalidOperationException($"fail #{attempt}");
            }

            Interlocked.Exchange(ref reconnectsAtSuccess, metrics.Snapshot().Reconnects);
            success.TrySetResult();
            return Task.CompletedTask;
        };

        var runner = new SourceRunner("src", session, FastBackoff, metrics, NullLogger.Instance, new FixedRandom());

        using var cts = new CancellationTokenSource();
        var runTask = runner.RunAsync(cts.Token);

        await success.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts.Cancel();
        await StopAsync(runTask);

        Assert.Equal((long)failures, Interlocked.Read(ref reconnectsAtSuccess));
        Assert.True(Volatile.Read(ref attempts) >= failures + 1);
    }

    [Fact]
    public async Task RunAsync_SecondRunnerProgressesWhileFirstFails()
    {
        var failingMetrics = new SourceMetrics("failing");
        var okMetrics = new SourceMetrics("ok");
        var failingAttempts = 0;
        var okAttempts = 0;
        var okReachedThree = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Func<CancellationToken, Task> failingSession = _ =>
        {
            Interlocked.Increment(ref failingAttempts);
            throw new InvalidOperationException("boom");
        };

        Func<CancellationToken, Task> okSession = _ =>
        {
            if (Interlocked.Increment(ref okAttempts) >= 3)
            {
                okReachedThree.TrySetResult();
            }

            return Task.CompletedTask;
        };

        var failing = new SourceRunner("failing", failingSession, FastBackoff, failingMetrics, NullLogger.Instance, new FixedRandom());
        var ok = new SourceRunner("ok", okSession, FastBackoff, okMetrics, NullLogger.Instance, new FixedRandom());

        using var cts = new CancellationTokenSource();
        var failingTask = failing.RunAsync(cts.Token);
        var okTask = ok.RunAsync(cts.Token);

        await okReachedThree.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts.Cancel();
        await StopAsync(Task.WhenAll(failingTask, okTask));

        Assert.True(Volatile.Read(ref okAttempts) >= 3);
        Assert.True(Volatile.Read(ref failingAttempts) >= 1);
    }

    private static async Task StopAsync(Task task)
    {
        try
        {
            await task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (OperationCanceledException)
        {
            // Expected: runners stop via cancellation.
        }
    }
}
