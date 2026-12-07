namespace Aggregator.Ingest;

/// <summary>
/// Настройки экспоненциальной задержки переподключения для <see cref="SourceRunner"/>.
/// Значения по умолчанию соответствуют архитектуре: 1 с стартовая задержка и потолок 30 с;
/// в тестах передаются миллисекундные значения, чтобы не ждать реальных секунд.
/// </summary>
public sealed record BackoffOptions
{
    /// <summary>Задержка перед первой попыткой переподключения; на каждом шаге удваивается.</summary>
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Потолок задержки: рост 2^n обрезается этим значением, чтобы паузы не разрастались.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);
}
