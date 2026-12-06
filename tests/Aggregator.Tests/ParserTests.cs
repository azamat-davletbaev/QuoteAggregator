using System.Text;
using Aggregator.Exchanges;
using Aggregator.Models;

namespace Aggregator.Tests;

public sealed class ParserTests
{
    private const string Source = "test";

    [Fact]
    public void AlphaParser_HappyPath_ReturnsNormalizedTick()
    {
        var parser = new AlphaParser();
        var json = """{"symbol":"BTCUSD","price":"43210.50","qty":0.5,"ts":1735689600123}""";

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out var tick);

        Assert.True(ok);
        Assert.Equal(Source, tick.Source);
        Assert.Equal("BTCUSD", tick.Ticker);
        Assert.Equal(43210.50m, tick.Price);
        Assert.Equal(0.5m, tick.Volume);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(1735689600123), tick.Timestamp);
    }

    [Fact]
    public void AlphaParser_Malformed_ReturnsFalse()
    {
        var parser = new AlphaParser();
        var json = """{"symbol":"BTCUSD","price":"43210.50","ts":1735689600123}"""; // missing qty

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out _);

        Assert.False(ok);
    }

    [Fact]
    public void BetaParser_HappyPath_ReturnsNormalizedTick()
    {
        var parser = new BetaParser();
        var json = """{"s":"BTC-USD","p":43210.5,"v":"0.5","t":"2026-11-30T10:00:00.123Z"}""";

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out var tick);

        Assert.True(ok);
        Assert.Equal(Source, tick.Source);
        Assert.Equal("BTCUSD", tick.Ticker);
        Assert.Equal(43210.5m, tick.Price);
        Assert.Equal(0.5m, tick.Volume);
        Assert.Equal(new DateTimeOffset(2026, 11, 30, 10, 0, 0, 123, TimeSpan.Zero), tick.Timestamp);
    }

    [Fact]
    public void BetaParser_Malformed_ReturnsFalse()
    {
        var parser = new BetaParser();
        var json = """{"s":"BTC-USD","p":43210.5,"v":"0.5"}"""; // missing t

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out _);

        Assert.False(ok);
    }

    [Fact]
    public void GammaParser_HappyPath_ReturnsNormalizedTick()
    {
        var parser = new GammaParser();
        var json = """{"e":"trade","data":{"pair":"BTC/USD","last":43210.5,"size":0.5,"time":1735689600.123}}""";

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out var tick);

        Assert.True(ok);
        Assert.Equal(Source, tick.Source);
        Assert.Equal("BTCUSD", tick.Ticker);
        Assert.Equal(43210.5m, tick.Price);
        Assert.Equal(0.5m, tick.Volume);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(1735689600123), tick.Timestamp);
    }

    [Fact]
    public void GammaParser_Malformed_ReturnsFalse()
    {
        var parser = new GammaParser();
        var json = """{"e":"trade","data":{"pair":"BTC/USD","last":43210.5,"size":0.5}}"""; // missing time

        var ok = parser.TryParse(Encoding.UTF8.GetBytes(json), Source, out _);

        Assert.False(ok);
    }
}
