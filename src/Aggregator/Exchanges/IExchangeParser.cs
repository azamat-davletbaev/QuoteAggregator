using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// Парсер кадра конкретной биржи. Контракт единый для всех форматов: метод никогда не бросает
/// исключений и возвращает <c>false</c> на битом кадре, чтобы одна плохая посылка не роняла поток.
/// Новая биржа подключается реализацией этого интерфейса и keyed-регистрацией в DI.
/// </summary>
public interface IExchangeParser
{
    /// <summary>
    /// Пытается превратить сырой JSON-кадр в нормализованный <see cref="Tick"/>.
    /// </summary>
    /// <param name="json">Кадр WebSocket в UTF-8 (непрерывный участок памяти).</param>
    /// <param name="source">Имя источника, записываемое в тик.</param>
    /// <param name="tick">Разобранный тик или <c>default</c>, если разбор не удался.</param>
    /// <returns><c>true</c>, если кадр корректен; <c>false</c> при любой ошибке формата.</returns>
    bool TryParse(ReadOnlySpan<byte> json, string source, out Tick tick);
}