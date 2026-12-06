using System.Diagnostics;
using Simulator.Formatting;

namespace Simulator;

sealed class FeedProducer(FeedState state, FeedOptions options) : BackgroundService
{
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
                // Stop sending but keep the socket open. Discard any accrued
                // demand so lifting the hang does not emit a catch-up burst.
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

    private void Broadcast(string json)
    {
        foreach (var client in state.Clients)
        {
            client.Value.Outgoing.Writer.TryWrite(json);
        }
    }
}
