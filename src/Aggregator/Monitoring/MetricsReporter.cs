using System.Text;

namespace Aggregator.Monitoring;

/// <summary>
/// Раз в 5 секунд пишет одну сводную строку метрик: счётчики источников, written/dropped
/// и заполненность очереди. Глубина очереди передаётся делегатом, поэтому сервис не знает
/// о типе канала и остаётся легко тестируемым.
/// </summary>
/// <param name="metrics">Источник снимков счётчиков.</param>
/// <param name="queueDepth">Текущее число элементов в канале.</param>
/// <param name="queueCapacity">Ёмкость канала для отображения в виде depth/capacity.</param>
/// <param name="logger">Логгер для сводной строки.</param>
public sealed class MetricsReporter(
    Metrics metrics,
    Func<int> queueDepth,
    int queueCapacity,
    ILogger<MetricsReporter> logger) : BackgroundService
{
    private static readonly TimeSpan Period = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Крутит таймер на 5 секунд и на каждом тике логирует снимок метрик; отмена при
    /// остановке хоста — штатное завершение.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки хоста.</param>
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
            // Штатная остановка хоста.
        }
    }

    /// <summary>
    /// Формирует и пишет одну строку метрик. Если Information выключен, ничего не собирает,
    /// чтобы не тратить CPU на построение строки в непродуктивном окружении.
    /// </summary>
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
