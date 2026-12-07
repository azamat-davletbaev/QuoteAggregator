using System.Text.Json;
using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// Парсер фида gamma — полезная нагрузка вложена в объект data:
/// {"e":"trade","data":{"pair":"BTC/USD","last":43210.5,"size":0.5,"time":1735689600.123}}.
/// Время приходит как unix-секунды с дробной частью (double).
/// </summary>
public sealed class GammaParser : IExchangeParser
{
    /// <summary>
    /// Разбирает кадр gamma, читая поля только из объекта data; остальные ветки JSON пропускаются.
    /// Дробные unix-секунды округляются до миллисекунд и переводятся в UTC.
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

                // Цикл также завершается, когда Read() упирается в конец обрезанного кадра.
                if (reader.TokenType != JsonTokenType.EndObject)
                {
                    return false;
                }
            }

            // Цикл также завершается, когда Read() упирается в конец обрезанного кадра.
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

            // Unix-секунды (дробные, double) -> UTC с точностью до миллисекунд.
            var unixMs = unixSeconds * 1000d;
            if (double.IsNaN(unixMs) || unixMs < long.MinValue || unixMs >= long.MaxValue)
            {
                return false;
            }

            // Значения вне допустимого диапазона DateTimeOffset отбрасываются catch-блоком ниже.
            var timestamp = DateTimeOffset.FromUnixTimeMilliseconds((long)Math.Round(unixMs, MidpointRounding.AwayFromZero));
            tick = new Tick(source, ticker, last, size, timestamp);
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
