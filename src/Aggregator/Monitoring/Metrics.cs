namespace Aggregator.Monitoring;

/// <summary>
/// Lock-free, thread-safe counters. Per-source counters are created up front from the
/// configured source names; unknown sources are ignored. All updates use Interlocked.
/// </summary>
public sealed class Metrics
{
    private readonly SourceMetrics[] _sources;
    private readonly Dictionary<string, SourceMetrics> _bySource;
    private long _written;
    private long _dropped;
    private long _batchFailures;

    public Metrics(IEnumerable<string> sourceNames)
    {
        var bySource = new Dictionary<string, SourceMetrics>(StringComparer.Ordinal);
        var sources = new List<SourceMetrics>();
        foreach (var name in sourceNames)
        {
            if (string.IsNullOrEmpty(name))
            {
                continue;
            }

            var metrics = new SourceMetrics(name);
            bySource[name] = metrics;
            sources.Add(metrics);
        }

        _bySource = bySource;
        _sources = sources.ToArray();
    }

    /// <summary>Per-source counters for the given source, or <c>null</c> when the source is not configured.</summary>
    public SourceMetrics? Get(string source) =>
        _bySource.TryGetValue(source, out var metrics) ? metrics : null;

    public void AddWritten(long count) => Interlocked.Add(ref _written, count);

    public void AddDropped(long count) => Interlocked.Add(ref _dropped, count);

    public void IncrementBatchFailures() => Interlocked.Increment(ref _batchFailures);

    /// <summary>An immutable point-in-time copy of all counters, for logging.</summary>
    public MetricsSnapshot Snapshot()
    {
        var sources = new SourceSnapshot[_sources.Length];
        for (var i = 0; i < _sources.Length; i++)
        {
            sources[i] = _sources[i].Snapshot();
        }

        return new MetricsSnapshot(
            sources,
            Interlocked.Read(ref _written),
            Interlocked.Read(ref _dropped),
            Interlocked.Read(ref _batchFailures));
    }
}

/// <summary>Per-source counters.</summary>
public sealed class SourceMetrics
{
    private long _received;
    private long _duplicates;
    private long _parseErrors;
    private long _reconnects;
    private long _connected;

    public SourceMetrics(string source)
    {
        Source = source;
    }

    public string Source { get; }

    public void IncrementReceived() => Interlocked.Increment(ref _received);

    public void IncrementDuplicates() => Interlocked.Increment(ref _duplicates);

    public void IncrementParseErrors() => Interlocked.Increment(ref _parseErrors);

    public void IncrementReconnects() => Interlocked.Increment(ref _reconnects);

    public void IncrementConnected() => Interlocked.Increment(ref _connected);

    public SourceSnapshot Snapshot() =>
        new(
            Source,
            Interlocked.Read(ref _received),
            Interlocked.Read(ref _duplicates),
            Interlocked.Read(ref _parseErrors),
            Interlocked.Read(ref _reconnects),
            Interlocked.Read(ref _connected));
}

public sealed record SourceSnapshot(
    string Source,
    long Received,
    long Duplicates,
    long ParseErrors,
    long Reconnects,
    long Connected);

public sealed record MetricsSnapshot(
    IReadOnlyList<SourceSnapshot> Sources,
    long Written,
    long Dropped,
    long BatchFailures);
