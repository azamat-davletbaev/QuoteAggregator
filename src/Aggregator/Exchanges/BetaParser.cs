using System.Globalization;
using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// beta feed format:
/// {"s":"BTC-USD","p":43210.5,"v":"0.5","t":"2026-11-30T10:00:00.123Z"}
/// p is a number, v a string, t ISO-8601.
/// </summary>
public sealed class BetaParser : IExchangeParser
{
    public bool TryParse(ReadOnlySpan<byte> json, string source, out Tick tick)
    {
        tick = default;

        try
        {
            var reader = new Utf8JsonReader(json);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? symbol = null;
            decimal price = default;
            var hasPrice = false;
            decimal volume = default;
            var hasVolume = false;
            string? timestamp = null;

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var name = reader.GetString();
                if (!reader.Read())
                {
                    return false;
                }

                switch (name)
                {
                    case "s":
                        if (!TickJson.TryReadString(ref reader, out symbol))
                        {
                            return false;
                        }

                        break;

                    case "p":
                        if (!TickJson.TryReadDecimal(ref reader, out price))
                        {
                            return false;
                        }

                        hasPrice = true;
                        break;

                    case "v":
                        if (!TickJson.TryReadDecimal(ref reader, out volume))
                        {
                            return false;
                        }

                        hasVolume = true;
                        break;

                    case "t":
                        if (!TickJson.TryReadString(ref reader, out timestamp))
                        {
                            return false;
                        }

                        break;

                    default:
                        reader.Skip();
                        break;
                }
            }

            // The loop also exits when Read() hits the end of a truncated payload.
            if (reader.TokenType != JsonTokenType.EndObject)
            {
                return false;
            }

            if (symbol is null || timestamp is null || !hasPrice || !hasVolume)
            {
                return false;
            }

            // A timestamp without an offset is treated as UTC instead of the machine's local time.
            if (!DateTimeOffset.TryParse(timestamp, CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsedTimestamp))
            {
                return false;
            }

            var ticker = TickJson.NormalizeTicker(symbol);
            if (ticker.Length == 0)
            {
                return false;
            }

            tick = new Tick(source, ticker, price, volume, parsedTimestamp.ToUniversalTime());
            return true;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or FormatException
                                       or KeyNotFoundException or ArgumentException)
        {
            // Malformed payload: the caller counts this as a parse error.
            return false;
        }
    }
}
