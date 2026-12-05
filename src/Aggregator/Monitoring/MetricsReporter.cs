using System.Text;

namespace Aggregator.Monitoring;

/// <summary>
/// Logs one aggregate metrics line every 5 seconds. Queue depth is supplied as a
/// delegate so this service never references the channel type directly.
/// </summary>
public sealed class MetricsReporter(
    Metrics metrics,
    Func<int> queueDepth,
    int queueCapacity,
    ILogger<MetricsReporter> logger) : BackgroundService
{
    private static readonly TimeSpan Period = TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Period);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                Log();
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    private void Log()
    {
        if (!logger.IsEnabled(LogLevel.Information))
        {
            return;
        }

        var snapshot = metrics.Snapshot();

        var sources = new StringBuilder();
        foreach (var source in snapshot.Sources)
        {
            if (sources.Length > 0)
            {
                sources.Append(' ');
            }

            sources
                .Append(source.Source)
                .Append(" rec=").Append(source.Received)
                .Append(" dups=").Append(source.Duplicates)
                .Append(" reconn=").Append(source.Reconnects)
                .Append(" conn=").Append(source.Connected);
        }

        logger.LogInformation(
            "metrics {Sources} written={Written} dropped={Dropped} queue={QueueDepth}/{QueueCapacity}",
            sources.ToString(),
            snapshot.Written,
            snapshot.Dropped,
            queueDepth(),
            queueCapacity);
    }
}
