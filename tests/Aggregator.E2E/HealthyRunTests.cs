using Aggregator.E2E.Infrastructure;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 1: в норме аггрегатор публикует строку метрик, в которой written растёт, очередь
/// не переполнена, а все три фида действительно принимают данные.
/// </summary>
public sealed class HealthyRunTests
{
    [Fact]
    [Trait("Category", "E2E")]
    public async Task HealthyRun_ProducesMetricsLine()
    {
        var first = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));

        // Строка пишется раз в 5 с, поэтому ждём появления следующей, а не спим фиксированно.
        var second = await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            snapshot => snapshot.Written > first.Written,
            TimeSpan.FromSeconds(20),
            "written должен расти между двумя снимками",
            static snapshot => snapshot.Describe());

        Assert.True(
            second.Written - first.Written > 0,
            $"written не вырос: {first.Written} -> {second.Written} ({second.Raw})");
        Assert.True(
            second.QueueDepth < second.QueueCapacity,
            $"очередь стоит на максимуме {second.QueueDepth}/{second.QueueCapacity}: писатель не успевает за фидами");
        Assert.True(second.QueueCapacity > 0, $"некорректная ёмкость очереди в строке: {second.Raw}");

        foreach (var source in new[] { "alpha", "beta", "gamma" })
        {
            var counters = second[source];
            Assert.True(
                counters.Received > 0,
                $"источник {source} не принял ни одного сообщения: rec={counters.Received} ({second.Raw})");
        }
    }
}
