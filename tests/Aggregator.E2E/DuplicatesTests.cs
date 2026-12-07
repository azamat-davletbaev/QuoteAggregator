using Aggregator.E2E.Infrastructure;
using Xunit.Abstractions;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 3: chaos/duplicates на beta. Повторы обязаны учитываться в dups и НЕ попадать в
/// пайплайн, то есть инвариант «принято = rec - dups = written + dropped + очередь» держится.
/// </summary>
public sealed class DuplicatesTests(ITestOutputHelper output)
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

    [Fact(DisplayName = "chaos/duplicates: дубликаты считаются, в базу не пишутся")]
    [Trait("Category", "E2E")]
    public async Task Duplicates_AreCountedNotStored()
    {
        var narrator = new TestNarrator(output);

        narrator.Step("Снимаю стартовые счётчики из строки метрик");
        var before = await MetricsProbe.WaitForLatestAsync(TimeSpan.FromSeconds(20));
        var betaDuplicatesBefore = before["beta"].Duplicates;
        narrator.Result(
            $"beta dups={betaDuplicatesBefore}, written={before.Written}, " +
            $"queue={before.QueueDepth}/{before.QueueCapacity}");

        narrator.Step($"POST /chaos/duplicates?on=true на Beta (порт {ChaosClient.BetaPort})");
        using var chaos = new ChaosClient();
        MetricsSnapshot withDuplicates;
        try
        {
            await chaos.SetDuplicatesAsync(ChaosClient.BetaPort, true);
            narrator.Result("дублирование включено: 10 % тиков пойдут дважды, новым клиентам — replay последних 20");

            narrator.Expect($"dups у beta вырастет минимум на {NoticeableDuplicates} (не дольше 30 с)");
            var started = Poll.Now;
            withDuplicates = await Poll.UntilAsync(
                MetricsProbe.LatestAsync,
                snapshot => snapshot["beta"].Duplicates >= betaDuplicatesBefore + NoticeableDuplicates,
                TimeSpan.FromSeconds(30),
                $"beta dups должен вырасти минимум на {NoticeableDuplicates}",
                static snapshot => snapshot.Describe());
            var duplicatesWait = Poll.Now - started;
            narrator.Result(
                $"dups вырос на {withDuplicates["beta"].Duplicates - betaDuplicatesBefore} " +
                $"за {TestNarrator.Sec(duplicatesWait)}: {betaDuplicatesBefore} -> {withDuplicates["beta"].Duplicates}");
        }
        finally
        {
            // Флаг обязан вернуться в исходное состояние даже при падении проверки.
            narrator.Step($"POST /chaos/duplicates?on=false на Beta (порт {ChaosClient.BetaPort}) — возвращаю флаг");
            await chaos.SetDuplicatesAsync(ChaosClient.BetaPort, false);
            narrator.Result("дублирование выключено");
        }

        Assert.True(
            withDuplicates["beta"].Duplicates - betaDuplicatesBefore >= NoticeableDuplicates,
            $"dups beta вырос недостаточно: {betaDuplicatesBefore} -> {withDuplicates["beta"].Duplicates}");

        // Снимок «после»: ждём, пока канал опустеет, чтобы в допуск попал только неполный батч.
        narrator.Step("Жду, пока канал опустеет после выключения дублей");
        narrator.Expect("queue станет 0/ёмкость (не дольше 15 с)");
        var drainStarted = Poll.Now;
        await Poll.UntilAsync(
            MetricsProbe.LatestAsync,
            static snapshot => snapshot.QueueDepth == 0,
            TimeSpan.FromSeconds(15),
            "канал должен опустеть после выключения дублей",
            static snapshot => snapshot.Describe());
        narrator.Result($"канал опустел за {TestNarrator.Sec(Poll.Now - drainStarted)}");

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

        narrator.Step("Сверяю приращения: записанное против принятого пайплайном");
        narrator.Expect(
            $"delta(written)+delta(dropped) совпадёт с delta(rec)-delta(dups) с допуском {InFlightTolerance}");

        Assert.True(
            Math.Abs(stored - accepted) <= InFlightTolerance,
            $"инвариант конвейера нарушен: delta(written)+delta(dropped)={stored}, " +
            $"delta(sum rec)-delta(sum dups)={accepted}, допуск {InFlightTolerance}. " +
            $"before: {before.Describe()} | after: {after.Describe()}");

        narrator.Result(
            $"записано (written+dropped) = {stored}, принято (rec-dups) = {accepted}, " +
            $"расхождение {Math.Abs(stored - accepted)} в пределах допуска {InFlightTolerance}; " +
            $"delta(dups)={deltaDuplicates}");
    }
}
