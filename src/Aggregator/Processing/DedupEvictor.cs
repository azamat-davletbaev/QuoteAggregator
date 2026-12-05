namespace Aggregator.Processing;

/// <summary>
/// Prunes expired dedup entries every 10 seconds so dedup memory stays bounded by rate * window.
/// </summary>
public sealed class DedupEvictor(Deduplicator deduplicator) : BackgroundService
{
    private static readonly TimeSpan Period = TimeSpan.FromSeconds(10);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Period);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                deduplicator.Evict();
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
