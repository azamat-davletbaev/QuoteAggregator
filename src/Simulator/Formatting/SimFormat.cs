using System.Globalization;

namespace Simulator.Formatting;

/// <summary>
/// Ручная сериализация тика в wire-формат своего фида. Строки собираются напрямую, без
/// JSON-сериализатора, чтобы точно контролировать типы полей (строка или число), точность
/// и представление времени — именно на этих различиях и проверяется парсер агрегатора.
/// </summary>
static class SimFormat
{
    /// <summary>
    /// Формирует JSON-строку тика в формате alpha (цена строкой, время unix ms), beta
    /// (время ISO-8601, объём строкой) или gamma (вложенный data, время unix-секунды с долями).
    /// Все числа пишутся через InvariantCulture, чтобы разделителем была точка.
    /// </summary>
    /// <param name="format">Целевой формат фида.</param>
    /// <param name="ticker">Тикер без разделителей (BTCUSD).</param>
    /// <param name="price">Цена сделки.</param>
    /// <param name="volume">Объём сделки.</param>
    /// <param name="timestamp">Метка времени тика (UTC).</param>
    /// <returns>Готовая JSON-строка для отправки клиенту.</returns>
    public static string Tick(FeedFormat format, string ticker, decimal price, decimal volume, DateTimeOffset timestamp)
    {
        switch (format)
        {
            case FeedFormat.Alpha:
            {
                var priceText = price.ToString("0.00######", CultureInfo.InvariantCulture);
                var qtyText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                return $"{{\"symbol\":\"{ticker}\",\"price\":\"{priceText}\",\"qty\":{qtyText},\"ts\":{timestamp.ToUnixTimeMilliseconds()}}}";
            }

            case FeedFormat.Beta:
            {
                var symbol = WithSeparator(ticker, '-');
                var priceText = price.ToString("0.########", CultureInfo.InvariantCulture);
                var volumeText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                var timeText = timestamp.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
                return $"{{\"s\":\"{symbol}\",\"p\":{priceText},\"v\":\"{volumeText}\",\"t\":\"{timeText}\"}}";
            }

            case FeedFormat.Gamma:
            {
                var pair = WithSeparator(ticker, '/');
                var lastText = price.ToString("0.########", CultureInfo.InvariantCulture);
                var sizeText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                var timeText = (timestamp.ToUnixTimeMilliseconds() / 1000.0).ToString("0.000", CultureInfo.InvariantCulture);
                return $"{{\"e\":\"trade\",\"data\":{{\"pair\":\"{pair}\",\"last\":{lastText},\"size\":{sizeText},\"time\":{timeText}}}}}";
            }

            default:
                throw new ArgumentOutOfRangeException(nameof(format), format, null);
        }
    }

    /// <summary>
    /// Вставляет разделитель в середину шестисимвольного тикера (BTCUSD -> BTC-USD / BTC/USD);
    /// тикеры другой длины возвращает без изменений, чтобы не портить формат.
    /// </summary>
    /// <param name="ticker">Исходный тикер.</param>
    /// <param name="separator">Символ-разделитель ('-' для beta, '/' для gamma).</param>
    private static string WithSeparator(string ticker, char separator)
    {
        return ticker.Length == 6
            ? $"{ticker[..3]}{separator}{ticker[3..]}"
            : ticker;
    }
}
