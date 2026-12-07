using Aggregator.E2E.Infrastructure;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 2: chaos/disconnect обрывает соединения beta. Beta обязана переподключиться и
/// возобновить приём, а alpha и gamma — продолжать работать всё это время (изоляция источников).
/// </summary>
public sealed class DisconnectReconnectTests
{
    [Fact]
    [Trait("Category", "E2E")]
    public async Task Disconnect_ReconnectsAndOthersKeepFlowing()
    {
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var betaBefore = before["beta"];
        var alphaBefore = before["alpha"];
        var gammaBefore = before["gamma"];

        using var chaos = new ChaosClient();
        await chaos.DisconnectAsync(ChaosClient.BetaPort);

        // Бюджет: backoff после живой сессии начинается с 1 с, поэтому переподключение быстрое.
        var deadline = Poll.Deadline(TimeSpan.FromSeconds(30));
        var lastSeen = before;
        var alphaReceived = alphaBefore.Received;
        var gammaReceived = gammaBefore.Received;
        var betaResumed = false;

        while (true)
        {
            var now = await MetricsProbe.LatestAsync();
            var alphaNow = now["alpha"].Received;
            var gammaNow = now["gamma"].Received;

            // Изоляция: пока beta рвётся и переподключается, остальные фиды только накапливают rec.
            Assert.True(
                alphaNow >= alphaReceived,
                $"alpha перестал расти во время сбоя beta: {alphaReceived} -> {alphaNow}");
            Assert.True(
                gammaNow >= gammaReceived,
                $"gamma перестал расти во время сбоя beta: {gammaReceived} -> {gammaNow}");

            alphaReceived = alphaNow;
            gammaReceived = gammaNow;
            lastSeen = now;

            var beta = now["beta"];
            betaResumed = beta.Reconnects > betaBefore.Reconnects && beta.Received > betaBefore.Received;
            if (betaResumed || Poll.Now >= deadline)
            {
                break;
            }

            await Task.Delay(Poll.Interval);
        }

        Assert.True(
            betaResumed,
            $"beta не переподключился и/или не возобновил приём. Последнее состояние: {lastSeen.Describe()}");

        var betaAfter = lastSeen["beta"];
        Assert.True(
            betaAfter.Reconnects >= betaBefore.Reconnects + 1,
            $"reconn beta не вырос: {betaBefore.Reconnects} -> {betaAfter.Reconnects}");
        Assert.True(
            betaAfter.Connected >= betaBefore.Connected + 1,
            $"conn beta не вырос хотя бы на 1: {betaBefore.Connected} -> {betaAfter.Connected}");
        Assert.True(
            lastSeen["alpha"].Received > alphaBefore.Received,
            $"alpha не принимал данные, пока beta переподключался: {alphaBefore.Received} -> {lastSeen["alpha"].Received}");
        Assert.True(
            lastSeen["gamma"].Received > gammaBefore.Received,
            $"gamma не принимал данные, пока beta переподключался: {gammaBefore.Received} -> {lastSeen["gamma"].Received}");
    }
}
