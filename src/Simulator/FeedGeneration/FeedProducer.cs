using System.Diagnostics;
using Simulator.Formatting;

namespace Simulator;

/// <summary>
/// Фоновый генератор тиков процесса-симулятора. Потребность в тиках накапливается по Stopwatch,
/// поэтому средняя частота держится близкой к --rate без дрейфа и без «догоняющего» залпа;
/// режим hang останавливает отправку, но оставляет сокеты открытыми.
/// </summary>
sealed class FeedProducer(FeedState state, FeedOptions options) : BackgroundService
{
    /// <summary>
    /// Крутит цикл генерации: раз в 10 мс пересчитывает, сколько тиков «пора» отправить,
    /// формирует их, кладёт в ring buffer и рассылает клиентам (с 10 % дублей при включённом chaos).
    /// В режиме hang накопленный долг сбрасывается, чтобы снятие паузы не дало всплеска.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки хоста.</param>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var ticksPerTimestamp = (double)options.Rate / Stopwatch.Frequency;
        var previous = Stopwatch.GetTimestamp();
        double due = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            var now = Stopwatch.GetTimestamp();
            due += (now - previous) * ticksPerTimestamp;
            previous = now;

            if (state.Hang)
            {
                // Перестаём отправлять, но оставляем сокет открытым. Накопленный долг
                // сбрасываем, чтобы снятие паузы не дало всплеска тиков.
                due = 0;
            }
            else
            {
                while (due >= 1.0)
                {
                    due -= 1.0;

                    var tick = state.NextTick();
                    var json = SimFormat.Tick(options.Format, tick.Ticker, tick.Price, tick.Volume, tick.Timestamp);

                    state.Remember(json);
                    Broadcast(json);

                    if (state.Duplicates && Random.Shared.NextDouble() < 0.10)
                    {
                        Broadcast(json);
                    }
                }
            }

            await Task.Delay(10, stoppingToken);
        }
    }

    /// <summary>
    /// Кладёт готовый JSON в очередь каждого подключённого клиента. Запись неблокирующая
    /// (<c>TryWrite</c>): медленный клиент не должен тормозить генерацию тиков.
    /// </summary>
    /// <param name="json">Сериализованный тик в формате своего фида.</param>
    private void Broadcast(string json)
    {
        foreach (var client in state.Clients)
        {
            client.Value.Outgoing.Writer.TryWrite(json);
        }
    }
}
