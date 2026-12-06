using System.Collections.Concurrent;

namespace Simulator;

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

    public ConcurrentDictionary<Guid, ClientSession> Clients { get; } = new();

    public bool Duplicates
    {
        get => Volatile.Read(ref _duplicates) != 0;
        set => Volatile.Write(ref _duplicates, value ? 1 : 0);
    }

    public bool Hang
    {
        get => Volatile.Read(ref _hang) != 0;
        set => Volatile.Write(ref _hang, value ? 1 : 0);
    }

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
