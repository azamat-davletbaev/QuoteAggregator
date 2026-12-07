using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// Парсер фида alpha — плоский JSON без вложенности:
/// {"symbol":"BTCUSD","price":"43210.50","qty":0.5,"ts":1735689600123}.
/// Цена приходит строкой, qty числом, ts — unix-время в миллисекундах.
/// </summary>
public sealed class AlphaParser : IExchangeParser
{
    /// <summary>
    /// Разбирает кадр alpha и требует наличия symbol, price, qty и ts; лишние поля пропускаются.
    /// Тикер нормализуется, время переводится из unix-миллисекунд в UTC.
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

            // Цикл также завершается, когда Read() упирается в конец обрезанного кадра.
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
            // Битый кадр: вызывающий код считает это ошибкой парсинга.
            return false;
        }
    }
}
