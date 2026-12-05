using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aggregator.Exchanges;

/// <summary>
/// Token reads and ticker normalization shared by the exchange parsers.
/// All parsers are fed a contiguous span, so <see cref="Utf8JsonReader.ValueSpan"/> is always available.
/// </summary>
internal static class TickJson
{
    /// <summary>Uppercases the ticker and removes separators: "BTC-USD" / "BTC/USD" -> "BTCUSD".</summary>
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

    /// <summary>Reads a JSON string, or the raw text of a JSON number, as a string.</summary>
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

    /// <summary>Reads a decimal from a JSON number or from a numeric string, using the invariant culture.</summary>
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

    /// <summary>Reads a long from a JSON number or from a numeric string, using the invariant culture.</summary>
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

    /// <summary>Reads a double from a JSON number or from a numeric string, using the invariant culture.</summary>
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
