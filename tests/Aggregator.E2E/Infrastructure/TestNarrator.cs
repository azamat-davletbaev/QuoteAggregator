using System.Globalization;
using Xunit.Abstractions;

namespace Aggregator.E2E.Infrastructure;

/// <summary>
/// Нарратив E2E-сценария в вывод теста на русском языке: <see cref="Step"/> нумерует начало
/// действия, <see cref="Expect"/> формулирует ожидание, <see cref="Result"/> подводит итог
/// с фактически измеренными числами. Вывод виден при
/// <c>dotnet test --logger "console;verbosity=detailed"</c>.
/// </summary>
/// <param name="output">Вывод конкретного теста xUnit.</param>
public sealed class TestNarrator(ITestOutputHelper output)
{
    private int _step;

    /// <summary>Начало действия: строка вида «Шаг 1. …» (нумерация автоматическая).</summary>
    /// <param name="text">Что именно делаю прямо сейчас.</param>
    public void Step(string text)
    {
        _step++;
        output.WriteLine($"Шаг {_step.ToString(CultureInfo.InvariantCulture)}. {text}");
    }

    /// <summary>Ожидание: что именно должно произойти и за какое время.</summary>
    /// <param name="text">Формулировка ожидания.</param>
    public void Expect(string text) => output.WriteLine($"Ожидаю: {text}");

    /// <summary>Итог шага или сценария: что получилось, по возможности с числами.</summary>
    /// <param name="text">Фактический результат.</param>
    public void Result(string text) => output.WriteLine($"Готово: {text}");

    /// <summary>Длительность в секундах с одним знаком — для чисел в строках итога.</summary>
    /// <param name="value">Измеренный интервал.</param>
    public static string Sec(TimeSpan value) =>
        value.TotalSeconds.ToString("0.0", CultureInfo.InvariantCulture) + " с";
}
