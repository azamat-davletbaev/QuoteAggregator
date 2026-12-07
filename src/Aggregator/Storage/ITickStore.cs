using Aggregator.Models;

namespace Aggregator.Storage;

/// <summary>
/// Записывает батч тиков в хранилище. Реализация обязана быть атомарной на уровне батча:
/// неудачная запись не должна оставлять частично вставленные строки (binary COPY это и даёт).
/// </summary>
public interface ITickStore
{
    /// <summary>
    /// Сохраняет весь батч одной операцией; при ошибке бросает исключение, и решение о ретрае
    /// принимает вызывающий код (<see cref="BatchWriterService"/>).
    /// </summary>
    /// <param name="batch">Тики для записи, обычно до <see cref="Processing.PipelineOptions.BatchSize"/> штук.</param>
    /// <param name="ct">Токен отмены записи.</param>
    /// <returns>Задача, завершающаяся, когда все строки батча записаны.</returns>
    Task WriteBatchAsync(IReadOnlyList<Tick> batch, CancellationToken ct);
}
