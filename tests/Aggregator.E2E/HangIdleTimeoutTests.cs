using Aggregator.E2E.Infrastructure;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 4: chaos/hang на gamma. Данные не приходят, поэтому срабатывает idle timeout (10 с):
/// gamma переподключается снова и снова, а после снятия паузы обязана возобновить приём.
/// </summary>
public sealed class HangIdleTimeoutTests
{
    [Fact]
    [Trait("Category", "E2E")]
    public async Task Hang_TriggersIdleTimeoutReconnect()
    {
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var gammaBefore = before["gamma"];

        using var chaos = new ChaosClient();

        // Бюджет времени: idle timeout 10 с, значит переподключение примерно раз в 10 с; на два
        // переподключения с backoff отводим 40 с, на возобновление приёма — ещё 20 с (40 + 20 = 60).
        var hung = default(MetricsSnapshot);
        try
        {
            await chaos.SetHangAsync(ChaosClient.GammaPort, true);

            hung = await Poll.UntilAsync(
                MetricsProbe.LatestAsync,
                snapshot => snapshot["gamma"].Reconnects >= gammaBefore.Reconnects + 2,
                TimeSpan.FromSeconds(40),
                "gamma должен переподключиться минимум дважды по idle timeout",
                static snapshot => snapshot.Describe());
        }
        finally
        {
            // Флаг обязан вернуться в исходное состояние даже при падении проверки.
            await chaos.SetHangAsync(ChaosClient.GammaPort, false);
        }

        Assert.True(
            hung["gamma"].Reconnects - gammaBefore.Reconnects >= 2,
            $"reconn gamma вырос меньше чем на 2: {gammaBefore.Reconnects} -> {hung["gamma"].Reconnects}");

        // Текущая «зависшая» сессия оборвётся по idle timeout не позже чем через 10 с, после чего
        // gamma подключится снова и rec снова начнёт расти.
        var resumed = await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            snapshot => snapshot["gamma"].Received > hung["gamma"].Received,
            TimeSpan.FromSeconds(20),
            "gamma должен возобновить приём после снятия hang",
            static snapshot => snapshot.Describe());

        Assert.True(
            resumed["gamma"].Received > hung["gamma"].Received,
            $"gamma так и не возобновил приём: rec={hung["gamma"].Received} -> {resumed["gamma"].Received}");
    }
}
