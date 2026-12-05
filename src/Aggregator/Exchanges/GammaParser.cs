using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// gamma feed format:
/// {"e":"trade","data":{"pair":"BTC/USD","last":43210.5,"size":0.5,"time":1735689600.123}}
/// nested payload, time is unix seconds as a double.
/// </summary>
public sealed class GammaParser : IExchangeParser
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

            string? pair = null;
            decimal last = default;
            var hasLast = false;
            decimal size = default;
            var hasSize = false;
            double unixSeconds = default;
            var hasTime = false;

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var name = reader.GetString();
                if (!reader.Read())
                {
                    return false;
                }

                if (name != "data" || reader.TokenType != JsonTokenType.StartObject)
                {
                    reader.Skip();
                    continue;
                }

                while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                {
                    var field = reader.GetString();
                    if (!reader.Read())
                    {
                        return false;
                    }

                    switch (field)
                    {
                        case "pair":
                            if (!TickJson.TryReadString(ref reader, out pair))
                            {
                                return false;
                            }

                            break;

                        case "last":
                            if (!TickJson.TryReadDecimal(ref reader, out last))
                            {
                                return false;
                            }

                            hasLast = true;
                            break;

                        case "size":
                            if (!TickJson.TryReadDecimal(ref reader, out size))
                            {
                                return false;
                            }

                            hasSize = true;
                            break;

                        case "time":
                            if (!TickJson.TryReadDouble(ref reader, out unixSeconds))
                            {
                                return false;
                            }

                            hasTime = true;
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
            }

            // The loop also exits when Read() hits the end of a truncated payload.
            if (reader.TokenType != JsonTokenType.EndObject)
            {
                return false;
            }

            if (pair is null || !hasLast || !hasSize || !hasTime)
            {
                return false;
            }

            var ticker = TickJson.NormalizeTicker(pair);
            if (ticker.Length == 0)
            {
                return false;
            }

            // Unix seconds (fractional, double) -> UTC with millisecond precision.
            var unixMs = unixSeconds * 1000d;
            if (double.IsNaN(unixMs) || unixMs < long.MinValue || unixMs >= long.MaxValue)
            {
                return false;
            }

            // Out-of-range values for DateTimeOffset are rejected by the catch below.
            var timestamp = DateTimeOffset.FromUnixTimeMilliseconds((long)Math.Round(unixMs, MidpointRounding.AwayFromZero));
            tick = new Tick(source, ticker, last, size, timestamp);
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
