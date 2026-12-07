using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aggregator.Exchanges;

/// <summary>
/// Чтение токенов и нормализация тикера, общие для всех парсеров бирж.
/// Парсеры получают непрерывный участок памяти, поэтому <see cref="Utf8JsonReader.ValueSpan"/>
/// всегда доступен и строки можно читать без лишних аллокаций.
/// </summary>
internal static class TickJson
{
    /// <summary>Переводит тикер в верхний регистр и удаляет разделители: "BTC-USD" / "BTC/USD" -> "BTCUSD".</summary>
    /// <param name="raw">Исходный тикер из кадра; может быть <c>null</c> или пустым.</param>
    /// <returns>Нормализованный тикер или пустая строка, если букв и цифр не осталось.</returns>
    public static string NormalizeTicker(string? raw)
    {
        if (string.IsNullOrEmpty(raw))
        {
            return string.Empty;
        }

        Span<char> buffer = raw.Length <= 128 ? stackalloc char[raw.Length] : new char[raw.Length];
        var length = 0;
        foreach (var c in raw)
        {
            if (char.IsLetterOrDigit(c))
            {
                buffer[length++] = char.ToUpperInvariant(c);
            }
        }

        return new string(buffer[..length]);
    }

    /// <summary>Читает JSON-строку, а также сырой текст JSON-числа в виде строки.</summary>
    /// <param name="reader">Читатель, стоящий на нужном токене.</param>
    /// <param name="value">Прочитанное значение или <c>null</c>, если токен не строка и не число.</param>
    /// <returns><c>true</c>, если значение удалось прочитать.</returns>
    public static bool TryReadString(ref Utf8JsonReader reader, out string? value)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.String:
                value = reader.GetString();
                return value is not null;

            case JsonTokenType.Number:
                value = Encoding.UTF8.GetString(reader.ValueSpan);
                return true;

            default:
                value = null;
                return false;
        }
    }

    /// <summary>Читает decimal из JSON-числа или из строки с числом, используя инвариантную культуру.</summary>
    /// <param name="reader">Читатель, стоящий на нужном токене.</param>
    /// <param name="value">Прочитанное значение или <c>default</c> при ошибке.</param>
    /// <returns><c>true</c>, если значение удалось разобрать.</returns>
    public static bool TryReadDecimal(ref Utf8JsonReader reader, out decimal value)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Number:
                return reader.TryGetDecimal(out value);

            case JsonTokenType.String:
                return decimal.TryParse(reader.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture,
                    out value);

            default:
                value = default;
                return false;
        }
    }

    /// <summary>Читает long из JSON-числа или из строки с числом, используя инвариантную культуру.</summary>
    /// <param name="reader">Читатель, стоящий на нужном токене.</param>
    /// <param name="value">Прочитанное значение или <c>default</c> при ошибке.</param>
    /// <returns><c>true</c>, если значение удалось разобрать.</returns>
    public static bool TryReadInt64(ref Utf8JsonReader reader, out long value)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Number:
                return reader.TryGetInt64(out value);

            case JsonTokenType.String:
                return long.TryParse(reader.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture,
                    out value);

            default:
                value = default;
                return false;
        }
    }

    /// <summary>
    /// Читает double из JSON-числа или из строки с числом, используя инвариантную культуру.
    /// Нужен для unix-секунд с дробной частью в формате gamma.
    /// </summary>
    /// <param name="reader">Читатель, стоящий на нужном токене.</param>
    /// <param name="value">Прочитанное значение или <c>default</c> при ошибке.</param>
    /// <returns><c>true</c>, если значение удалось разобрать.</returns>
    public static bool TryReadDouble(ref Utf8JsonReader reader, out double value)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Number:
                return reader.TryGetDouble(out value);

            case JsonTokenType.String:
                return double.TryParse(reader.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture,
                    out value);

            default:
                value = default;
                return false;
        }
    }
}
