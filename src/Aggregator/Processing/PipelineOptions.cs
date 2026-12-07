namespace Aggregator.Processing;

/// <summary>
/// Настройки секции конфигурации "Pipeline": размеры буферов, таймауты, окно дедупликации
/// и политика ретраев записи. Здесь смоделированы только те поля, которые реально
/// используются компонентами конвейера; значения по умолчанию — рабочие для 3 источников.
/// </summary>
public sealed class PipelineOptions
{
    /// <summary>Имя секции конфигурации.</summary>
    public const string SectionName = "Pipeline";

    /// <summary>Длина окна дедупликации в секундах.</summary>
    public int DedupWindowSec { get; set; } = 60;

    /// <summary>Ёмкость ограниченного канала ingest-а; задаёт предел памяти между приёмом и записью.</summary>
    public int ChannelCapacity { get; set; } = 10000;

    /// <summary>Idle timeout WebSocket в секундах: применяется вокруг каждого приёма кадра.</summary>
    public int IdleTimeoutSec { get; set; } = 10;

    /// <summary>Сколько тиков накапливать до принудительного сброса батча в хранилище.</summary>
    public int BatchSize { get; set; } = 1000;

    /// <summary>Сколько миллисекунд ждать наполнения батча, считая от его первого элемента, прежде чем сбросить неполный.</summary>
    public int FlushIntervalMs { get; set; } = 200;

    /// <summary>Сколько повторов записи делать после первой неудачной попытки (всего попыток — на одну больше).</summary>
    public int DbMaxRetries { get; set; } = 5;

    /// <summary>Сколько времени отведено на финальный слив канала при остановке; остаток считается потерянным.</summary>
    public int DrainTimeoutSec { get; set; } = 10;
}
