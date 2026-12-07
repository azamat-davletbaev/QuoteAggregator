using System.Collections.Concurrent;
using Aggregator.Models;
using Microsoft.Extensions.Options;

namespace Aggregator.Processing;

/// <summary>
/// Отбрасывает повторные тики в пределах скользящего окна. Ключ дедупликации —
/// (Source, Ticker, Timestamp, Price, Volume); записи, вышедшие за окно,
/// вычищает <see cref="DedupEvictor"/>.
/// </summary>
/// <remarks>
/// Потокобезопасен без блокировок: <see cref="ConcurrentDictionary{TKey,TValue}"/>.TryAdd
/// атомарен, поэтому из нескольких потоков на один ключ принимается ровно один тик.
/// Память ограничена сверху как «скорость потока * окно».
/// </remarks>
public sealed class Deduplicator
{
    private readonly ConcurrentDictionary<DedupKey, long> _seen = new();
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _window;

    /// <summary>
    /// Задаёт длину окна из <see cref="PipelineOptions.DedupWindowSec"/> (минимум 1 с).
    /// </summary>
    /// <param name="options">Настройки конвейера.</param>
    /// <param name="timeProvider">Часы для отметок и проверки TTL; по умолчанию системные.</param>
    public Deduplicator(IOptions<PipelineOptions> options, TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _window = TimeSpan.FromSeconds(Math.Max(1, options.Value.DedupWindowSec));
    }

    /// <summary>
    /// Пытается зарегистрировать тик в окне. Регистрация атомарна: при одновременной подаче
    /// одного и того же тика из нескольких потоков примет его только один.
    /// </summary>
    /// <param name="tick">Проверяемый тик.</param>
    /// <returns><c>true</c>, если тик новый и принят; <c>false</c>, если это дубликат внутри окна.</returns>
    public bool TryAccept(in Tick tick)
    {
        var key = new DedupKey(tick.Source, tick.Ticker, tick.Timestamp, tick.Price, tick.Volume);
        return _seen.TryAdd(key, _timeProvider.GetTimestamp());
    }

    /// <summary>
    /// Удаляет записи, которые провисели в окне дольше его длины, освобождая память.
    /// Вызывается периодически из фонового сервиса, а не на каждом тике.
    /// </summary>
    public void Evict()
    {
        var now = _timeProvider.GetTimestamp();
        foreach (var entry in _seen)
        {
            if (_timeProvider.GetElapsedTime(entry.Value, now) >= _window)
            {
                _seen.TryRemove(entry.Key, out _);
            }
        }
    }

    /// <summary>
    /// Полный состав полей тика, образующий ключ дедупликации: совпадение всех пяти значений
    /// означает повтор, даже если тик пришёл повторно после переподключения.
    /// </summary>
    private readonly record struct DedupKey(
        string Source,
        string Ticker,
        DateTimeOffset Timestamp,
        decimal Price,
        decimal Volume);
}
