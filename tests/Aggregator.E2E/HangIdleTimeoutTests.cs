using Aggregator.E2E.Infrastructure;
using Xunit.Abstractions;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 4: chaos/hang на gamma. Данные не приходят, поэтому срабатывает idle timeout (10 с):
/// gamma переподключается снова и снова, а после снятия паузы обязана возобновить приём.
/// </summary>
public sealed class HangIdleTimeoutTests(ITestOutputHelper output)
{
    [Fact(DisplayName = "chaos/hang: idle timeout срабатывает за 10 с, происходит переподключение")]
    [Trait("Category", "E2E")]
    public async Task Hang_TriggersIdleTimeoutReconnect()
    {
        var narrator = new TestNarrator(output);

        narrator.Step("Снимаю стартовые счётчики Gamma из строки метрик");
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var gammaBefore = before["gamma"];
        narrator.Result(
            $"gamma reconn={gammaBefore.Reconnects}, conn={gammaBefore.Connected}, rec={gammaBefore.Received}");

        using var chaos = new ChaosClient();

        // Бюджет времени: idle timeout 10 с, значит переподключение примерно раз в 10 с; на два
        // переподключения с backoff отводим 40 с, на возобновление приёма — ещё 20 с (40 + 20 = 60).
        var hung = default(MetricsSnapshot);
        try
        {
            narrator.Step($"POST /chaos/hang?on=true на Gamma (порт {ChaosClient.GammaPort})");
            await chaos.SetHangAsync(ChaosClient.GammaPort, true);
            narrator.Result("фид «повешен»: сокет открыт, данных нет — работать должен idle timeout");

            narrator.Expect("idle timeout 10 с сработает минимум дважды: reconn у gamma вырастет на 2 (до 40 с)");
            var hangStarted = Poll.Now;
            hung = await Poll.UntilAsync(
                MetricsProbe.LatestAsync,
                snapshot => snapshot["gamma"].Reconnects >= gammaBefore.Reconnects + 2,
                TimeSpan.FromSeconds(40),
                "gamma должен переподключиться минимум дважды по idle timeout",
                static snapshot => snapshot.Describe());
            var hangElapsed = Poll.Now - hangStarted;
            var reconnects = hung["gamma"].Reconnects - gammaBefore.Reconnects;
            narrator.Result(
                $"reconn вырос на {reconnects} за {TestNarrator.Sec(hangElapsed)} " +
                $"({gammaBefore.Reconnects} -> {hung["gamma"].Reconnects}), " +
                $"в среднем одно переподключение за {TestNarrator.Sec(hangElapsed / reconnects)}");
        }
        finally
        {
            // Флаг обязан вернуться в исходное состояние даже при падении проверки.
            narrator.Step($"POST /chaos/hang?on=false на Gamma (порт {ChaosClient.GammaPort}) — снимаю паузу");
            await chaos.SetHangAsync(ChaosClient.GammaPort, false);
            narrator.Result("пауза снята: фид снова отправляет данные");
        }

        Assert.True(
            hung["gamma"].Reconnects - gammaBefore.Reconnects >= 2,
            $"reconn gamma вырос меньше чем на 2: {gammaBefore.Reconnects} -> {hung["gamma"].Reconnects}");

        // Текущая «зависшая» сессия оборвётся по idle timeout не позже чем через 10 с, после чего
        // gamma подключится снова и rec снова начнёт расти.
        narrator.Step("Жду возобновления приёма у gamma");
        narrator.Expect("rec у gamma вырастет после снятия паузы (не дольше 20 с)");
        var resumedStarted = Poll.Now;
        var resumed = await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            snapshot => snapshot["gamma"].Received > hung["gamma"].Received,
            TimeSpan.FromSeconds(20),
            "gamma должен возобновить приём после снятия hang",
            static snapshot => snapshot.Describe());

        Assert.True(
            resumed["gamma"].Received > hung["gamma"].Received,
            $"gamma так и не возобновил приём: rec={hung["gamma"].Received} -> {resumed["gamma"].Received}");
        narrator.Result(
            $"приём возобновился за {TestNarrator.Sec(Poll.Now - resumedStarted)}: " +
            $"rec {hung["gamma"].Received} -> {resumed["gamma"].Received}, " +
            $"reconn={resumed["gamma"].Reconnects}, conn={resumed["gamma"].Connected}");
    }
}
