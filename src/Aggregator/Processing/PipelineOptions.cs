namespace Aggregator.Processing;

/// <summary>
/// Settings for the <c>Pipeline</c> configuration section. Only the fields currently
/// consumed by the processing components are modeled.
/// </summary>
public sealed class PipelineOptions
{
    public const string SectionName = "Pipeline";

    /// <summary>Deduplication window in seconds.</summary>
    public int DedupWindowSec { get; set; } = 60;

    /// <summary>Bounded channel capacity for the ingest pipeline.</summary>
    public int ChannelCapacity { get; set; } = 10000;

    /// <summary>Websocket idle timeout in seconds, applied around each receive.</summary>
    public int IdleTimeoutSec { get; set; } = 10;

    /// <summary>Number of ticks buffered before a batch is flushed to storage.</summary>
    public int BatchSize { get; set; } = 1000;

    /// <summary>Maximum time in milliseconds before a partial batch is flushed (measured from its first item).</summary>
    public int FlushIntervalMs { get; set; } = 200;

    /// <summary>Maximum number of write retries after the first failed attempt.</summary>
    public int DbMaxRetries { get; set; } = 5;

    /// <summary>How long the final channel drain may take before remaining ticks are dropped.</summary>
    public int DrainTimeoutSec { get; set; } = 10;
}
