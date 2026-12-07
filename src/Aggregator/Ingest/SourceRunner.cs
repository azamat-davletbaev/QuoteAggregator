using Aggregator.Monitoring;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingest;

/// <summary>
/// Бесконечно прогоняет сессию одного источника: после любого сбоя или закрытия соединения
/// ждёт экспоненциально растущую (с потолком и jitter) паузу и подключается заново.
/// Сессия передаётся как <see cref="Func{CancellationToken, Task}"/>, поэтому runner тестируется без сокетов.
/// </summary>
public sealed class SourceRunner
{
    private readonly string _sourceName;
    private readonly Func<CancellationToken, Task> _session;
    private readonly BackoffOptions _backoff;
    private readonly SourceMetrics? _metrics;
    private readonly ILogger _logger;
    private readonly Random _random;

    /// <summary>
    /// Создаёт runner для одного источника.
    /// </summary>
    /// <param name="sourceName">Имя источника для логов.</param>
    /// <param name="session">Одна попытка подключения и приёма данных; бросает исключение при обрыве.</param>
    /// <param name="backoff">Стартовая задержка и потолок между переподключениями.</param>
    /// <param name="metrics">Счётчики источника; по ним же определяется, было ли соединение живым.</param>
    /// <param name="logger">Логгер для событий connect/disconnect/error.</param>
    /// <param name="random">Источник случайности для jitter; по умолчанию <see cref="Random.Shared"/>.</param>
    public SourceRunner(
        string sourceName,
        Func<CancellationToken, Task> session,
        BackoffOptions backoff,
        SourceMetrics? metrics,
        ILogger logger,
        Random? random = null)
    {
        _sourceName = sourceName;
        _session = session;
        _backoff = backoff;
        _metrics = metrics;
        _logger = logger;
        _random = random ?? Random.Shared;
    }

    /// <summary>
    /// Крутит сессию до отмены токена. Каждый обрыв логируется, считается в reconn и ведёт к паузе;
    /// если сессия успела принять хотя бы одно сообщение, backoff сбрасывается, чтобы короткий
    /// сбой не поднимал задержку до потолка. Отмена пробрасывается наружу как штатное завершение.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки хоста; отмена — единственный «тихий» выход.</param>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var attempt = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            var receivedBefore = ReadReceived();

            _logger.LogInformation("source '{Source}' connecting", _sourceName);

            Exception? error = null;
            try
            {
                await _session(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                // Отмена (остановка хоста) — единственный «тихий» выход; пробрасываем её наверх.
                throw;
            }
            catch (Exception ex)
            {
                error = ex;
                _logger.LogError(ex, "source '{Source}' error: {Message}", _sourceName, ex.Message);
            }

            // Сессия, принявшая хотя бы одно сообщение, была живой: сбрасываем backoff,
            // чтобы короткий сбой не поднял задержку до потолка.
            if (ReadReceived() > receivedBefore)
            {
                attempt = 0;
            }

            _metrics?.IncrementReconnects();
            _logger.LogInformation("source '{Source}' disconnected", _sourceName);

            var delay = NextDelay(attempt);
            attempt++;

            await Task.Delay(delay, cancellationToken);
        }
    }

    /// <summary>Текущее число принятых сообщений источника или 0, если метрики не переданы.</summary>
    private long ReadReceived() => _metrics?.Snapshot().Received ?? 0;

    /// <summary>
    /// Считает паузу перед переподключением: initial * 2^attempt с потолком <see cref="BackoffOptions.MaxDelay"/>
    /// и равномерным jitter в диапазоне [0, потолок], чтобы источники не бились в сервер синхронно.
    /// </summary>
    /// <param name="attempt">Номер подряд идущей неудачной попытки (0 — первая).</param>
    private TimeSpan NextDelay(int attempt)
    {
        // Экспонента с потолком: initial * 2^attempt, затем полный jitter в [0, потолок].
        var exponent = Math.Min(attempt, 40);
        var exponentialMs = _backoff.InitialDelay.TotalMilliseconds * Math.Pow(2.0, exponent);
        var cappedMs = Math.Min(exponentialMs, _backoff.MaxDelay.TotalMilliseconds);
        var jitteredMs = cappedMs * _random.NextDouble();
        return TimeSpan.FromMilliseconds(jitteredMs);
    }
}
