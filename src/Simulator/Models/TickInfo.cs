namespace Simulator;

/// <summary>
/// Один сгенерированный тик до сериализации: тикер, цена, объём и метка времени UTC.
/// </summary>
/// <param name="Ticker">Тикер в нормализованном виде (BTCUSD, ETHUSD, EURUSD).</param>
/// <param name="Price">Текущая цена после шага случайного блуждания.</param>
/// <param name="Volume">Случайный объём сделки.</param>
/// <param name="Timestamp">Момент генерации по <see cref="TimeProvider"/> в UTC.</param>
readonly record struct TickInfo(string Ticker, decimal Price, decimal Volume, DateTimeOffset Timestamp);
