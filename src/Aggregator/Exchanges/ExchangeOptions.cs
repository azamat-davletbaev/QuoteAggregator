namespace Aggregator.Exchanges;

/// <summary>
/// One configured exchange feed: its source name, websocket URL and parser key.
/// Bound from the "Exchanges" configuration array.
/// </summary>
public sealed class ExchangeOptions
{
    public const string SectionName = "Exchanges";

    public string Name { get; set; } = string.Empty;

    public string Url { get; set; } = string.Empty;

    public string Parser { get; set; } = string.Empty;
}
