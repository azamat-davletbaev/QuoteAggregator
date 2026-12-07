using System.Collections.Concurrent;

namespace Simulator;

/// <summary>
/// Общее состояние процесса-симулятора: подключённые клиенты, текущие цены (случайное блуждание),
/// ring buffer последних отправленных сообщений для replay и флаги chaos.
/// </summary>
/// <remarks>
/// Цены и кольцевой буфер меняются под одним lock, чтобы пара «сгенерировать тик — запомнить его»
/// была согласованной; одиночные флаги chaos меняются через Volatile и блокировки не требуют.
/// </remarks>
sealed class FeedState(TimeProvider timeProvider)
{
    private readonly object _gate = new();
    private readonly string[] _tickers = new[] { "BTCUSD", "ETHUSD", "EURUSD" };
    private readonly decimal[] _prices = new[] { 43000m, 3000m, 1.08m };
    private readonly string[] _ring = new string[20];
    private int _head;
    private int _count;
    private int _index;
    private int _duplicates;
    private int _hang;

    /// <summary>Подключённые клиенты по id сессии; добавление и удаление потокобезопасны.</summary>
    public ConcurrentDictionary<Guid, ClientSession> Clients { get; } = new();

    /// <summary>
    /// Флаг chaos/duplicates: включает случайные повторные отправки и replay последних тиков
    /// каждому новому клиенту.
    /// </summary>
    public bool Duplicates
    {
        get => Volatile.Read(ref _duplicates) != 0;
        set => Volatile.Write(ref _duplicates, value ? 1 : 0);
    }

    /// <summary>
    /// Флаг chaos/hang: сокеты остаются открытыми, но генератор перестаёт слать тики
    /// (проверка idle timeout на стороне агрегатора).
    /// </summary>
    public bool Hang
    {
        get => Volatile.Read(ref _hang) != 0;
        set => Volatile.Write(ref _hang, value ? 1 : 0);
    }

    /// <summary>
    /// Генерирует следующий тик: тикеры перебираются по кругу, цена сдвигается случайным
    /// дрейфом до ±0.1 % и округляется до 2 знаков (для EURUSD — до 5), но не опускается
    /// до нуля; объём — случайное значение 0.01..1.00. Время берётся из <see cref="TimeProvider"/>.
    /// </summary>
    /// <returns>Тик с уже обновлённой внутренней ценой.</returns>
    public TickInfo NextTick()
    {
        lock (_gate)
        {
            var i = _index;
            _index = (_index + 1) % _tickers.Length;

            var drift = (decimal)((Random.Shared.NextDouble() - 0.5) * 0.002);
            var scale = _tickers[i] == "EURUSD" ? 5 : 2;
            var price = Math.Round(_prices[i] * (1m + drift), scale, MidpointRounding.AwayFromZero);
            if (price <= 0m)
            {
                price = 0.01m;
            }
            _prices[i] = price;

            var volume = Math.Round(0.01m + (decimal)Random.Shared.NextDouble() * 0.99m, 2, MidpointRounding.AwayFromZero);
            return new TickInfo(_tickers[i], price, volume, timeProvider.GetUtcNow());
        }
    }

    /// <summary>
    /// Кладёт уже отправленный JSON в кольцевой буфер последних 20 сообщений —
    /// источник replay-а для новых клиентов в режиме chaos/duplicates.
    /// </summary>
    /// <param name="json">Сериализованный тик.</param>
    public void Remember(string json)
    {
        lock (_gate)
        {
            _ring[_head] = json;
            _head = (_head + 1) % _ring.Length;
            if (_count < _ring.Length)
            {
                _count++;
            }
        }
    }

    /// <summary>
    /// Отдаёт копию кольцевого буфера от старых сообщений к новым; копия делается под lock,
    /// поэтому отправлять её клиенту можно без удержания блокировки.
    /// </summary>
    /// <returns>Массив до 20 последних JSON-сообщений (возможно пустой).</returns>
    public string[] SnapshotRing()
    {
        lock (_gate)
        {
            var snapshot = new string[_count];
            var start = (_head - _count + _ring.Length) % _ring.Length;
            for (var i = 0; i < _count; i++)
            {
                snapshot[i] = _ring[(start + i) % _ring.Length];
            }

            return snapshot;
        }
    }
}
