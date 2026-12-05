using System.Collections.Concurrent;
using Aggregator.Models;
using Microsoft.Extensions.Options;

namespace Aggregator.Processing;

/// <summary>
/// Rejects duplicate ticks within a rolling window. The dedup key is
/// (Source, Ticker, Timestamp, Price, Volume); <see cref="DedupEvictor"/> prunes
/// entries that fall outside the window.
/// </summary>
public sealed class Deduplicator
{
    private readonly ConcurrentDictionary<DedupKey, long> _seen = new();
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _window;

    public Deduplicator(IOptions<PipelineOptions> options, TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _window = TimeSpan.FromSeconds(Math.Max(1, options.Value.DedupWindowSec));
    }

    /// <summary>Returns <c>true</c> when the tick is new (accepted); <c>false</c> when it is a duplicate.</summary>
    public bool TryAccept(in Tick tick)
    {
        var key = new DedupKey(tick.Source, tick.Ticker, tick.Timestamp, tick.Price, tick.Volume);
        return _seen.TryAdd(key, _timeProvider.GetTimestamp());
    }

    /// <summary>Removes entries older than the dedup window.</summary>
    public void Evict()
    {
        var now = _timeProvider.GetTimestamp();
        foreach (var entry in _seen)
        {
            if (_timeProvider.GetElapsedTime(entry.Value, now) >= _window)
            {
                _seen.TryRemove(entry.Key, out _);
            }
        }
    }

    private readonly record struct DedupKey(
        string Source,
        string Ticker,
        DateTimeOffset Timestamp,
        decimal Price,
        decimal Volume);
}
