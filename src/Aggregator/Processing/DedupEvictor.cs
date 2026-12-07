namespace Aggregator.Processing;

/// <summary>
/// Фоновая уборка дедупликатора: каждые 10 секунд удаляет записи, вышедшие за окно,
/// чтобы память дедупликации оставалась порядка «скорость потока * окно», а не росла бесконечно.
/// </summary>
public sealed class DedupEvictor(Deduplicator deduplicator) : BackgroundService
{
    private static readonly TimeSpan Period = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Крутит таймер и на каждом тике вызывает <see cref="Deduplicator.Evict"/>;
    /// отмена при остановке хоста — штатное завершение.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки хоста.</param>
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
            // Штатная остановка хоста.
        }
    }
}