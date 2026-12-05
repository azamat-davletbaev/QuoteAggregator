using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// alpha feed format:
/// {"symbol":"BTCUSD","price":"43210.50","qty":0.5,"ts":1735689600123}
/// price is a string, qty a number, ts unix milliseconds.
/// </summary>
public sealed class AlphaParser : IExchangeParser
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
            decimal quantity = default;
            var hasQuantity = false;
            long unixMs = default;
            var hasTs = false;

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var name = reader.GetString();
                if (!reader.Read())
                {
                    return false;
                }

                switch (name)
                {
                    case "symbol":
                        if (!TickJson.TryReadString(ref reader, out symbol))
                        {
                            return false;
                        }

                        break;

                    case "price":
                        if (!TickJson.TryReadDecimal(ref reader, out price))
                        {
                            return false;
                        }

                        hasPrice = true;
                        break;

                    case "qty":
                        if (!TickJson.TryReadDecimal(ref reader, out quantity))
                        {
                            return false;
                        }

                        hasQuantity = true;
                        break;

                    case "ts":
                        if (!TickJson.TryReadInt64(ref reader, out unixMs))
                        {
                            return false;
                        }

                        hasTs = true;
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

            if (symbol is null || !hasPrice || !hasQuantity || !hasTs)
            {
                return false;
            }

            var ticker = TickJson.NormalizeTicker(symbol);
            if (ticker.Length == 0)
            {
                return false;
            }

            tick = new Tick(source, ticker, price, quantity, DateTimeOffset.FromUnixTimeMilliseconds(unixMs));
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
