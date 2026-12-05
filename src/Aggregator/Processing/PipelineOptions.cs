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
}
