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
}
