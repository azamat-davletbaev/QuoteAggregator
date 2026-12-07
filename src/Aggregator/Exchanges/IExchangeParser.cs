using Aggregator.Models;

namespace Aggregator.Exchanges;

public interface IExchangeParser
{
    bool TryParse(ReadOnlySpan<byte> json, string source, out Tick tick);
}