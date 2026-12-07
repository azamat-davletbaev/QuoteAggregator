using Aggregator.E2E.Infrastructure;
using Xunit.Abstractions;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 5: приращение числа строк в таблице ticks равно приращению written (минус dropped) за
/// тот же интервал. Абсолютные значения не сравниваются: written — счётчик процесса, count(*) —
/// всё, что когда-либо попало в базу, включая прошлые запуски.
/// </summary>
public sealed class PersistenceTests(ITestOutputHelper output)
{
    /// <summary>
    /// Свежесть metrics-строки: счётчики в ней отстают от текущих на её возраст, поэтому оба
    /// сравнения делаются по строке не старше 1 с (иначе расхождение достигало бы 5 с трафика).
    /// </summary>
    private static readonly TimeSpan MaxLineAge = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Допуск «в полёте»: count(*) снимается отдельным процессом psql (~0,3 с на вызов) чуть позже
    /// строки метрик, поэтому между замерами успевает пройти до ~1,3 с трафика с каждой стороны
    /// (2 × 1,3 с × 900 тиков/с ≈ 2300) плюс неполный батч писателя (до 1000). Итого 4000 тиков.
    /// </summary>
    private const long InFlightTolerance = 4000;

    /// <summary>Минимальный рост written, чтобы приращение заметно превышало допуск.</summary>
    private const long MinWrittenDelta = 12000;

    [Fact(DisplayName = "Persistence: приращение count(*) совпадает с приращением written")]
    [Trait("Category", "E2E")]
    public async Task Persistence_RowCountMatchesWrittenDelta()
    {
        var narrator = new TestNarrator(output);

        narrator.Step("Снимаю свежую строку метрик и текущий count(*) из базы");
        var before = await MetricsProbe.FreshAsync(MaxLineAge, TimeSpan.FromSeconds(20));
        var rowsBefore = await PsqlQuery.CountTicksAsync();
        narrator.Result(
            $"count(*)= {rowsBefore}, written={before.Written}, dropped={before.Dropped}, " +
            $"возраст строки метрик {(int)before.Age.TotalMilliseconds} мс");

        narrator.Step($"Накапливаю трафик: жду роста written минимум на {MinWrittenDelta}");
        narrator.Expect($"written вырастет на {MinWrittenDelta} не дольше чем за 40 с");
        var started = Poll.Now;
        var deadline = Poll.Deadline(TimeSpan.FromSeconds(40));
        MetricsSnapshot after;
        while (true)
        {
            after = await MetricsProbe.FreshAsync(MaxLineAge, TimeSpan.FromSeconds(15));
            if (after.Written >= before.Written + MinWrittenDelta)
            {
                break;
            }

            Assert.True(
                Poll.Now < deadline,
                $"written не вырос на {MinWrittenDelta}: {before.Written} -> {after.Written}");
            await Task.Delay(Poll.Interval);
        }

        var collectWait = Poll.Now - started;
        narrator.Result(
            $"written вырос на {after.Written - before.Written} за {TestNarrator.Sec(collectWait)}: " +
            $"{before.Written} -> {after.Written}");

        narrator.Step("Снимаю count(*) после накопления");
        var rowsAfter = await PsqlQuery.CountTicksAsync();
        narrator.Result($"count(*)= {rowsAfter} (было {rowsBefore}, приращение {rowsAfter - rowsBefore})");

        var deltaRows = rowsAfter - rowsBefore;
        var deltaWritten = after.Written - before.Written;
        var deltaDropped = after.Dropped - before.Dropped;
        var expected = deltaWritten - deltaDropped;

        narrator.Step("Сверяю приращения строк в базе и счётчиков аггрегатора");
        narrator.Expect($"delta(count(*)) совпадёт с delta(written)-delta(dropped) с допуском {InFlightTolerance}");

        Assert.True(deltaRows > 0, $"число строк в ticks не выросло: {rowsBefore} -> {rowsAfter}");
        Assert.True(
            Math.Abs(deltaRows - expected) <= InFlightTolerance,
            $"delta(count(*)={deltaRows}) != delta(written)-delta(dropped)={expected} " +
            $"(written {before.Written} -> {after.Written}, dropped {before.Dropped} -> {after.Dropped}, " +
            $"допуск {InFlightTolerance}). before: {before.Describe()} | after: {after.Describe()}");

        narrator.Result(
            $"delta(count(*)={deltaRows}) против delta(written)-delta(dropped)={expected}, " +
            $"расхождение {Math.Abs(deltaRows - expected)} в пределах допуска {InFlightTolerance}");
    }
}
