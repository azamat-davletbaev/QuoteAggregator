using Aggregator.E2E.Infrastructure;

namespace Aggregator.E2E;

/// <summary>
/// Сценарий 5: приращение числа строк в таблице ticks равно приращению written (минус dropped) за
/// тот же интервал. Абсолютные значения не сравниваются: written — счётчик процесса, count(*) —
/// всё, что когда-либо попало в базу, включая прошлые запуски.
/// </summary>
public sealed class PersistenceTests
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

    [Fact]
    [Trait("Category", "E2E")]
    public async Task Persistence_RowCountMatchesWrittenDelta()
    {
        var before = await MetricsProbe.FreshAsync(MaxLineAge, TimeSpan.FromSeconds(20));
        var rowsBefore = await PsqlQuery.CountTicksAsync();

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

        var rowsAfter = await PsqlQuery.CountTicksAsync();

        var deltaRows = rowsAfter - rowsBefore;
        var deltaWritten = after.Written - before.Written;
        var deltaDropped = after.Dropped - before.Dropped;
        var expected = deltaWritten - deltaDropped;

        Assert.True(deltaRows > 0, $"число строк в ticks не выросло: {rowsBefore} -> {rowsAfter}");
        Assert.True(
            Math.Abs(deltaRows - expected) <= InFlightTolerance,
            $"delta(count(*)={deltaRows}) != delta(written)-delta(dropped)={expected} " +
            $"(written {before.Written} -> {after.Written}, dropped {before.Dropped} -> {after.Dropped}, " +
            $"допуск {InFlightTolerance}). before: {before.Describe()} | after: {after.Describe()}");
    }
}
