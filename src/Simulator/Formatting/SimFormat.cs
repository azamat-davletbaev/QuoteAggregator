using System.Globalization;

namespace Simulator.Formatting;

static class SimFormat
{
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

    private static string WithSeparator(string ticker, char separator)
    {
        return ticker.Length == 6
            ? $"{ticker[..3]}{separator}{ticker[3..]}"
            : ticker;
    }
}
