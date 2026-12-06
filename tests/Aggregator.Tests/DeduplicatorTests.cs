using System.Collections.Concurrent;
using Aggregator.Models;
using Aggregator.Processing;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.Tests;

public sealed class DeduplicatorTests
{
    [Fact]
    public void TryAccept_SameTickTwice_SecondIsDuplicate()
    {
        var dedup = CreateDeduplicator(new FakeTimeProvider());
        var tick = NewTick(1_700_000_000_000L);

        Assert.True(dedup.TryAccept(tick));
        Assert.False(dedup.TryAccept(tick));
    }

    [Fact]
    public void TryAccept_AfterWindowExpiryAndEvict_AcceptsAgain()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var dedup = CreateDeduplicator(time);
        var tick = NewTick(1_700_000_000_000L);

        Assert.True(dedup.TryAccept(tick));
        Assert.False(dedup.TryAccept(tick));

        time.Advance(TimeSpan.FromSeconds(61));
        dedup.Evict();

        Assert.True(dedup.TryAccept(tick));
    }

    [Fact]
    public void TryAccept_ConcurrentSameKeys_ExactlyOneAcceptPerKey()
    {
        var dedup = CreateDeduplicator(new FakeTimeProvider());
        var ticks = Enumerable.Range(0, 200)
            .Select(i => new Tick(
                "alpha",
                $"TICKER{i}",
                100m + i,
                1m,
                DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000L + i)))
            .ToArray();

        var accepted = 0;
        var errors = new ConcurrentQueue<Exception>();

        var threads = Enumerable.Range(0, 8)
            .Select(_ => new Thread(() =>
            {
                try
                {
                    foreach (var tick in ticks)
                    {
                        if (dedup.TryAccept(tick))
                        {
                            Interlocked.Increment(ref accepted);
                        }
                    }
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }))
            .ToArray();

        foreach (var thread in threads)
        {
            thread.Start();
        }

        foreach (var thread in threads)
        {
            thread.Join();
        }

        Assert.Empty(errors);
        Assert.Equal(ticks.Length, accepted);
    }

    private static Tick NewTick(long ms) =>
        new("alpha", "BTCUSD", 43210.5m, 0.5m, DateTimeOffset.FromUnixTimeMilliseconds(ms));

    private static Deduplicator CreateDeduplicator(TimeProvider time) =>
        new(Options.Create(new PipelineOptions { DedupWindowSec = 60 }), time);
}
