using System.Globalization;
using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// Парсер фида beta — плоский JSON с короткими именами полей:
/// {"s":"BTC-USD","p":43210.5,"v":"0.5","t":"2026-11-30T10:00:00.123Z"}.
/// Цена числом, объём строкой, время в ISO-8601.
/// </summary>
public sealed class BetaParser : IExchangeParser
{
    /// <summary>
    /// Разбирает кадр beta; время из ISO-8601 без смещения трактуется как UTC,
    /// а не как локальное время машины, и затем приводится к UTC.
    /// </summary>
    /// <param name="json">Сырой кадр WebSocket в UTF-8.</param>
    /// <param name="source">Имя источника, записываемое в тик.</param>
    /// <param name="tick">Разобранный тик или <c>default</c> при ошибке.</param>
    /// <returns><c>true</c> при успешном разборе, <c>false</c> на неполном или битом кадре.</returns>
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

            // Цикл также завершается, когда Read() упирается в конец обрезанного кадра.
            if (reader.TokenType != JsonTokenType.EndObject)
            {
                return false;
            }

            if (symbol is null || timestamp is null || !hasPrice || !hasVolume)
            {
                return false;
            }

            // Время без смещения трактуется как UTC, а не как локальное время машины.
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
            // Битый кадр: вызывающий код считает это ошибкой парсинга.
            return false;
        }
    }
}
