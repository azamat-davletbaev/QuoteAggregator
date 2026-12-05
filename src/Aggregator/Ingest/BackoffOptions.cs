namespace Aggregator.Ingest;

/// <summary>
/// Backoff settings for <see cref="SourceRunner"/>. Defaults follow the architecture
/// (1s initial, capped at 30s); tests can pass millisecond values.
/// </summary>
public sealed record BackoffOptions
{
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromSeconds(1);

    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);
}
