namespace Aggregator.Exchanges;

/// <summary>
/// Одна настроенная биржа: имя источника, адрес WebSocket-фида и ключ парсера.
/// Список таких записей биндится из секции конфигурации "Exchanges" и определяет,
/// сколько <see cref="Ingest.SourceRunner"/>-ов будет запущено.
/// </summary>
public sealed class ExchangeOptions
{
    /// <summary>Имя секции конфигурации, из которой читается список бирж.</summary>
    public const string SectionName = "Exchanges";

    /// <summary>Имя источника; попадает в тики, метрики и логи.</summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>Адрес WebSocket-фида (ws:// или wss://).</summary>
    public string Url { get; set; } = string.Empty;

    /// <summary>Ключ парсера в DI: alpha, beta или gamma.</summary>
    public string Parser { get; set; } = string.Empty;
}
