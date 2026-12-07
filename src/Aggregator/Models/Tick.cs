namespace Aggregator.Models;

/// <summary>
/// Одна нормализованная сделка, готовая к дедупликации и записи в хранилище.
/// Единый тип для всех бирж: парсеры разных форматов приводят кадры именно к нему,
/// поэтому дальше по конвейеру источник данных уже не важен.
/// </summary>
/// <param name="Source">Имя источника из конфигурации (alpha, beta, gamma).</param>
/// <param name="Ticker">Нормализованный тикер: верхний регистр, разделители удалены (BTC-USD / BTC/USD -> BTCUSD).</param>
/// <param name="Price">Цена сделки.</param>
/// <param name="Volume">Объём (количество) сделки.</param>
/// <param name="Timestamp">Время сделки по данным биржи, приведённое к UTC.</param>
public readonly record struct Tick(
    string Source,
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTimeOffset Timestamp);
