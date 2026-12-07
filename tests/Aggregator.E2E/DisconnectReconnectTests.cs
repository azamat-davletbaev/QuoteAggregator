using Aggregator.E2E.Infrastructure;
using Xunit.Abstractions;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 2: chaos/disconnect обрывает соединения alpha. Alpha обязана переподключиться и
/// возобновить приём, а beta и gamma — продолжать работать всё это время (изоляция источников).
/// </summary>
public sealed class DisconnectReconnectTests(ITestOutputHelper output)
{
    [Fact(DisplayName = "chaos/disconnect: Alpha переподключается, остальные фиды продолжают писать")]
    [Trait("Category", "E2E")]
    public async Task Disconnect_ReconnectsAndOthersKeepFlowing()
    {
        var narrator = new TestNarrator(output);

        narrator.Step("Снимаю стартовые счётчики из строки метрик");
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var alphaBefore = before["alpha"];
        var betaBefore = before["beta"];
        var gammaBefore = before["gamma"];
        narrator.Result(
            $"alpha reconn={alphaBefore.Reconnects}, conn={alphaBefore.Connected}, rec={alphaBefore.Received}; " +
            $"beta rec={betaBefore.Received}, gamma rec={gammaBefore.Received}");

        narrator.Step($"POST /chaos/disconnect на Alpha (порт {ChaosClient.AlphaPort})");
        using var chaos = new ChaosClient();
        await chaos.DisconnectAsync(ChaosClient.AlphaPort);
        narrator.Result("симулятор оборвал соединение; переподключается уже сам аггрегатор");

        narrator.Expect(
            "reconn/conn у Alpha растут, а у Beta и Gamma reconn не меняется — их rec продолжает расти");

        // Бюджет: backoff после живой сессии начинается с 1 с, поэтому переподключение быстрое.
        var started = Poll.Now;
        var deadline = Poll.Deadline(TimeSpan.FromSeconds(30));
        var lastSeen = before;
        var betaReceived = betaBefore.Received;
        var gammaReceived = gammaBefore.Received;
        var alphaResumed = false;

        while (true)
        {
            var now = await MetricsProbe.LatestAsync();
            var betaNow = now["beta"].Received;
            var gammaNow = now["gamma"].Received;

            // Изоляция: пока alpha рвётся и переподключается, остальные фиды только накапливают rec.
            Assert.True(
                betaNow >= betaReceived,
                $"beta перестал расти во время сбоя alpha: {betaReceived} -> {betaNow}");
            Assert.True(
                gammaNow >= gammaReceived,
                $"gamma перестал расти во время сбоя alpha: {gammaReceived} -> {gammaNow}");

            betaReceived = betaNow;
            gammaReceived = gammaNow;
            lastSeen = now;

            var alpha = now["alpha"];
            alphaResumed = alpha.Reconnects > alphaBefore.Reconnects && alpha.Received > alphaBefore.Received;
            if (alphaResumed || Poll.Now >= deadline)
            {
                break;
            }

            await Task.Delay(Poll.Interval);
        }

        var elapsed = Poll.Now - started;
        Assert.True(
            alphaResumed,
            $"alpha не переподключился и/или не возобновил приём. Последнее состояние: {lastSeen.Describe()}");

        var alphaAfter = lastSeen["alpha"];
        var betaAfter = lastSeen["beta"];
        var gammaAfter = lastSeen["gamma"];

        Assert.True(
            alphaAfter.Reconnects >= alphaBefore.Reconnects + 1,
            $"reconn alpha не вырос: {alphaBefore.Reconnects} -> {alphaAfter.Reconnects}");
        Assert.True(
            alphaAfter.Connected >= alphaBefore.Connected + 1,
            $"conn alpha не вырос хотя бы на 1: {alphaBefore.Connected} -> {alphaAfter.Connected}");
        Assert.True(
            betaAfter.Received > betaBefore.Received,
            $"beta не принимал данные, пока alpha переподключался: {betaBefore.Received} -> {betaAfter.Received}");
        Assert.True(
            gammaAfter.Received > gammaBefore.Received,
            $"gamma не принимал данные, пока alpha переподключался: {gammaBefore.Received} -> {gammaAfter.Received}");
        Assert.True(
            betaAfter.Reconnects == betaBefore.Reconnects,
            $"сбой alpha задел beta: reconn {betaBefore.Reconnects} -> {betaAfter.Reconnects}");
        Assert.True(
            gammaAfter.Reconnects == gammaBefore.Reconnects,
            $"сбой alpha задел gamma: reconn {gammaBefore.Reconnects} -> {gammaAfter.Reconnects}");

        narrator.Result(
            $"alpha переподключился за {TestNarrator.Sec(elapsed)}: " +
            $"reconn {alphaBefore.Reconnects} -> {alphaAfter.Reconnects}, " +
            $"conn {alphaBefore.Connected} -> {alphaAfter.Connected}, " +
            $"rec {alphaBefore.Received} -> {alphaAfter.Received}");
        narrator.Result(
            $"изоляция подтверждена: beta rec +{betaAfter.Received - betaBefore.Received}, " +
            $"gamma rec +{gammaAfter.Received - gammaBefore.Received}, " +
            $"reconn у обоих не изменился ({betaAfter.Reconnects}, {gammaAfter.Reconnects})");
    }
}
