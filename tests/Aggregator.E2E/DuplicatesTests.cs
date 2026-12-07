using Aggregator.E2E.Infrastructure;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 3: chaos/duplicates на beta. Повторы обязаны учитываться в dups и НЕ попадать в
/// пайплайн, то есть инвариант «принято = rec - dups = written + dropped + очередь» держится.
/// </summary>
public sealed class DuplicatesTests
{
    /// <summary>
    /// Допуск «в полёте»: тики, которые уже приняты, но ещё не видны ни в written, ни в dropped, —
    /// это текущий неполный батч (до 1000 тиков) плюс пара незавершённых COPY, а также то, что
    /// строка метрик читается чуть раньше/позже, чем приходит ответ COPY. Постоянное значение
    /// очереди в норме равно 0, поэтому сравнение идёт с допуском, а не «в ноль».
    /// </summary>
    private const long InFlightTolerance = 2000;

    /// <summary>Минимум дублей, который считается заметным ростом за окно наблюдения.</summary>
    private const long NoticeableDuplicates = 20;

    [Fact]
    [Trait("Category", "E2E")]
    public async Task Duplicates_AreCountedNotStored()
    {
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var betaDuplicatesBefore = before["beta"].Duplicates;

        using var chaos = new ChaosClient();
        MetricsSnapshot withDuplicates;
        try
        {
            await chaos.SetDuplicatesAsync(ChaosClient.BetaPort, true);

            withDuplicates = await Poll.UntilAsync(
                MetricsProbe.LatestAsync,
                snapshot => snapshot["beta"].Duplicates >= betaDuplicatesBefore + NoticeableDuplicates,
                TimeSpan.FromSeconds(30),
                $"beta dups должен вырасти минимум на {NoticeableDuplicates}",
                static snapshot => snapshot.Describe());
        }
        finally
        {
            // Флаг обязан вернуться в исходное состояние даже при падении проверки.
            await chaos.SetDuplicatesAsync(ChaosClient.BetaPort, false);
        }

        Assert.True(
            withDuplicates["beta"].Duplicates - betaDuplicatesBefore >= NoticeableDuplicates,
            $"dups beta вырос недостаточно: {betaDuplicatesBefore} -> {withDuplicates["beta"].Duplicates}");

        // Снимок «после»: ждём, пока канал опустеет, чтобы в допуск попал только неполный батч.
        await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            static snapshot => snapshot.QueueDepth == 0,
            TimeSpan.FromSeconds(15),
            "канал должен опустеть после выключения дублей",
            static snapshot => snapshot.Describe());

        var after = await MetricsProbe.LatestAsync();

        Assert.True(
            after["beta"].Duplicates > before["beta"].Duplicates,
            $"dups beta не вырос за тест: {before["beta"].Duplicates} -> {after["beta"].Duplicates}");

        var deltaWritten = after.Written - before.Written;
        var deltaDropped = after.Dropped - before.Dropped;
        var deltaReceived = after.ReceivedSum - before.ReceivedSum;
        var deltaDuplicates = after.DuplicatesSum - before.DuplicatesSum;

        var stored = deltaWritten + deltaDropped;
        var accepted = deltaReceived - deltaDuplicates;

        Assert.True(
            Math.Abs(stored - accepted) <= InFlightTolerance,
            $"инвариант конвейера нарушен: delta(written)+delta(dropped)={stored}, " +
            $"delta(sum rec)-delta(sum dups)={accepted}, допуск {InFlightTolerance}. " +
            $"before: {before.Describe()} | after: {after.Describe()}");
    }
}
