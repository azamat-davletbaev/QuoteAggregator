using Aggregator.E2E.Infrastructure;
using Xunit.Abstractions;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 1: в норме аггрегатор публикует строку метрик, в которой written растёт, очередь
/// не переполнена, а все три фида действительно принимают данные.
/// </summary>
public sealed class HealthyRunTests(ITestOutputHelper output)
{
    [Fact(DisplayName = "Нормальный прогон: строка метрик приходит, written растёт")]
    [Trait("Category", "E2E")]
    public async Task HealthyRun_ProducesMetricsLine()
    {
        var narrator = new TestNarrator(output);

        narrator.Step("Жду первую строку метрик в логе аггрегатора");
        var first = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        narrator.Result(
            $"строка есть: written={first.Written}, dropped={first.Dropped}, queue={first.QueueDepth}/{first.QueueCapacity}");

        // Строка пишется раз в 5 с, поэтому ждём появления следующей, а не спим фиксированно.
        narrator.Step("Жду следующий снимок, у которого written больше первого");
        narrator.Expect("written вырастет между двумя снимками строки метрик (не дольше 20 с)");
        var started = Poll.Now;
        var second = await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            snapshot => snapshot.Written > first.Written,
            TimeSpan.FromSeconds(20),
            "written должен расти между двумя снимками",
            static snapshot => snapshot.Describe());
        var writtenWait = Poll.Now - started;

        Assert.True(
            second.Written - first.Written > 0,
            $"written не вырос: {first.Written} -> {second.Written} ({second.Raw})");
        narrator.Result(
            $"written вырос на {second.Written - first.Written} за {TestNarrator.Sec(writtenWait)}: " +
            $"{first.Written} -> {second.Written}");

        narrator.Step("Проверяю очередь и приём у каждого из трёх фидов");
        narrator.Expect("queue меньше ёмкости, а rec у alpha, beta и gamma больше нуля");

        var alpha = second["alpha"];
        var beta = second["beta"];
        var gamma = second["gamma"];

        Assert.True(
            second.QueueDepth < second.QueueCapacity,
            $"очередь стоит на максимуме {second.QueueDepth}/{second.QueueCapacity}: писатель не успевает за фидами");
        Assert.True(second.QueueCapacity > 0, $"некорректная ёмкость очереди в строке: {second.Raw}");

        foreach (var counters in new[] { alpha, beta, gamma })
        {
            Assert.True(
                counters.Received > 0,
                $"источник {counters.Source} не принял ни одного сообщения: rec={counters.Received} ({second.Raw})");
        }

        narrator.Result(
            $"очередь {second.QueueDepth}/{second.QueueCapacity}; rec: " +
            $"alpha={alpha.Received}, beta={beta.Received}, gamma={gamma.Received}");
    }
}
