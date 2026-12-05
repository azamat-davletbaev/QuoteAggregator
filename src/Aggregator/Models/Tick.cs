namespace Aggregator.Models;

/// <summary>
/// One normalized trade tick, ready for dedup and storage.
/// </summary>
/// <param name="Source">Configured source/exchange name (e.g. alpha, beta, gamma).</param>
/// <param name="Ticker">Normalized ticker: uppercased, separators removed (BTC-USD / BTC/USD -> BTCUSD).</param>
/// <param name="Price">Trade price.</param>
/// <param name="Volume">Trade volume/quantity.</param>
/// <param name="Timestamp">Exchange timestamp in UTC.</param>
public readonly record struct Tick(
    string Source,
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTimeOffset Timestamp);
