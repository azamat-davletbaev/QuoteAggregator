using System.Threading.Channels;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Microsoft.Extensions.Options;

namespace Aggregator.Storage;

/// <summary>
/// Единственный потребитель ingest-канала. Копит тики и сбрасывает батч, когда набралось
/// <see cref="PipelineOptions.BatchSize"/> элементов или с момента добавления первого элемента
/// прошло <see cref="PipelineOptions.FlushIntervalMs"/>.
/// </summary>
/// <remarks>
/// Неудачная запись повторяется с задержками 200/400/800/1600/3200 мс (6 попыток при
/// DbMaxRetries = 5); после последней попытки батч отбрасывается, целиком уходит в счётчик
/// dropped и пишется ошибкой в лог — конвейер не встаёт из-за БД, но потери всегда измерены
/// и видны. Пока батч ретраится, чтение канала продолжается, поэтому источники не блокируются
/// дольше, чем позволяет заполненный канал. После закрытия канала остаток сливается в пределах
/// <see cref="PipelineOptions.DrainTimeoutSec"/>, затем выполняется финальный flush.
/// </remarks>
public sealed class BatchWriterService : BackgroundService
{
    private static readonly TimeSpan RetryBaseDelay = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan RetryMaxDelay = TimeSpan.FromSeconds(5);

    private readonly Channel<Tick> _channel;
    private readonly ITickStore _store;
    private readonly Metrics _metrics;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<BatchWriterService> _logger;

    private readonly int _batchSize;
    private readonly TimeSpan _flushInterval;
    private readonly int _dbMaxRetries;
    private readonly TimeSpan _drainTimeout;
    private readonly CancellationTokenSource _flushCts = new();

    /// <summary>
    /// Читает настройки батчинга и ретраев; нулевые и отрицательные значения приводятся
    /// к безопасному минимуму, чтобы конфигурация не могла сломать цикл записи.
    /// </summary>
    /// <param name="channel">Канал, из которого читаются тики.</param>
    /// <param name="store">Хранилище для записи батчей.</param>
    /// <param name="options">Размер батча, интервал flush, число ретраев, таймаут слива.</param>
    /// <param name="metrics">Счётчики written/dropped/batchFailures.</param>
    /// <param name="logger">Логгер ошибок записи и итогового flush.</param>
    /// <param name="timeProvider">Часы для замера интервала flush; по умолчанию системные.</param>
    public BatchWriterService(
        Channel<Tick> channel,
        ITickStore store,
        IOptions<PipelineOptions> options,
        Metrics metrics,
        ILogger<BatchWriterService> logger,
        TimeProvider? timeProvider = null)
    {
        _channel = channel;
        _store = store;
        _metrics = metrics;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;

        var opts = options.Value;
        _batchSize = Math.Max(1, opts.BatchSize);
        _flushInterval = TimeSpan.FromMilliseconds(Math.Max(1, opts.FlushIntervalMs));
        _dbMaxRetries = Math.Max(0, opts.DbMaxRetries);
        _drainTimeout = TimeSpan.FromSeconds(Math.Max(1, opts.DrainTimeoutSec));
    }

    /// <summary>
    /// Главный цикл записи: копит батч до <see cref="_batchSize"/> или до истечения интервала,
    /// отправляет его на запись и после закрытия канала (или отмены хоста) сливает остаток
    /// с ограничением по времени, после чего логирует итоговое число записанных тиков.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки хоста; отмена переводит сервис в режим слива.</param>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<Tick>(_batchSize);
        var writes = new List<Task>();
        long? firstItemTs = null;

        try
        {
            try
            {
                while (true)
                {
                    var signal = await WaitForReadOrIntervalAsync(batch, firstItemTs, stoppingToken);

                    if (signal == ReadSignal.FlushInterval)
                    {
                        Handoff(batch, writes);
                        batch = new List<Tick>(_batchSize);
                        firstItemTs = null;
                        continue;
                    }

                    if (signal == ReadSignal.Completed)
                    {
                        break;
                    }

                    while (_channel.Reader.TryRead(out var tick))
                    {
                        if (batch.Count == 0)
                        {
                            firstItemTs = _timeProvider.GetTimestamp();
                        }

                        batch.Add(tick);

                        if (batch.Count >= _batchSize)
                        {
                            Handoff(batch, writes);
                            batch = new List<Tick>(_batchSize);
                            firstItemTs = null;
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Остановка хоста: проваливаемся вниз к ограниченному по времени сливу.
            }

            var finalFlushed = await DrainAsync(batch);
            await Task.WhenAll(writes);
            _logger.LogInformation("final flush complete: wrote {Count} ticks", finalFlushed);
        }
        finally
        {
            _flushCts.Cancel();
            _flushCts.Dispose();
        }
    }

    /// <summary>
    /// Что произошло при ожидании данных: пришёл элемент, истёк интервал flush для
    /// неполного батча или канал закрыт и больше данных не будет.
    /// </summary>
    private enum ReadSignal
    {
        /// <summary>В канале есть данные, можно читать.</summary>
        ItemAvailable,

        /// <summary>Интервал flush истёк — пора сбрасывать неполный батч.</summary>
        FlushInterval,

        /// <summary>Канал закрыт и пуст: чтение завершено.</summary>
        Completed,
    }

    /// <summary>
    /// Ждёт либо появления данных, либо остатка интервала flush, в зависимости от того,
    /// пуст батч или нет. Ожидание прерывается по токену хоста (отмена пробрасывается выше).
    /// </summary>
    /// <param name="batch">Текущий накапливаемый батч.</param>
    /// <param name="firstItemTs">Метка времени добавления первого элемента батча или <c>null</c>.</param>
    /// <param name="ct">Токен остановки хоста.</param>
    /// <returns>Сигнал, определяющий следующее действие цикла.</returns>
    private async Task<ReadSignal> WaitForReadOrIntervalAsync(List<Tick> batch, long? firstItemTs, CancellationToken ct)
    {
        if (batch.Count == 0)
        {
            return await _channel.Reader.WaitToReadAsync(ct) ? ReadSignal.ItemAvailable : ReadSignal.Completed;
        }

        var remaining = _flushInterval - _timeProvider.GetElapsedTime(firstItemTs!.Value);
        if (remaining <= TimeSpan.Zero)
        {
            return ReadSignal.FlushInterval;
        }

        using var intervalCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        intervalCts.CancelAfter(remaining);
        try
        {
            var canRead = await _channel.Reader.WaitToReadAsync(intervalCts.Token);
            return canRead ? ReadSignal.ItemAvailable : ReadSignal.Completed;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // Истёк остаток интервала flush, а не отмена хоста: это сигнал сбросить неполный батч.
            return ReadSignal.FlushInterval;
        }
    }

    /// <summary>
    /// Отдаёт заполненный батч на запись в отдельную задачу, чтобы чтение канала не ждало БД.
    /// Список завершённых задач периодически подчищается, чтобы он не рос при долгой работе.
    /// </summary>
    /// <param name="batch">Батч для записи; пустой батч игнорируется.</param>
    /// <param name="writes">Список уже запущенных задач записи, ожидаемых при остановке.</param>
    private void Handoff(List<Tick> batch, List<Task> writes)
    {
        if (batch.Count == 0)
        {
            return;
        }

        writes.Add(FlushAsync(batch, _flushCts.Token));
        if (writes.Count >= 64)
        {
            writes.RemoveAll(static t => t.IsCompleted);
        }
    }

    /// <summary>
    /// Пишет батч, повторяя попытку с экспоненциальной задержкой. После первой успешной записи
    /// тики попадают в written; когда ретраи исчерпаны, батч отбрасывается и учитывается
    /// в dropped с записью ошибки в лог. Отмена (остановка/слив) тоже считается потерей батча.
    /// </summary>
    /// <param name="batch">Батч для записи.</param>
    /// <param name="ct">Токен отмены: по нему прерывается и запись, и пауза между попытками.</param>
    /// <returns>Число записанных тиков (0, если батч отброшен или отменён).</returns>
    private async Task<int> FlushAsync(IReadOnlyList<Tick> batch, CancellationToken ct)
    {
        var failures = 0;
        while (true)
        {
            try
            {
                await _store.WriteBatchAsync(batch, ct);
                _metrics.AddWritten(batch.Count);
                return batch.Count;
            }
            catch (OperationCanceledException)
            {
                // Отмена (остановка хоста или слив): батч считается потерянным и уходит в dropped.
                _metrics.AddDropped(batch.Count);
                return 0;
            }
            catch (Exception ex)
            {
                _metrics.IncrementBatchFailures();

                if (failures >= _dbMaxRetries)
                {
                    _metrics.AddDropped(batch.Count);
                    _logger.LogError(
                        ex,
                        "Dropped {Count} ticks after {Attempts} failed write attempts",
                        batch.Count,
                        failures + 1);
                    return 0;
                }

                failures++;
                var delay = NextBackoff(failures - 1);
                if (failures >= _dbMaxRetries)
                {
                    _logger.LogWarning(
                        ex,
                        "Batch write failed (retry {Retry}/{Max}); giving up, dropping batch of {Count} ticks",
                        failures,
                        _dbMaxRetries,
                        batch.Count);
                }
                else
                {
                    _logger.LogWarning(
                        ex,
                        "Batch write failed (retry {Retry}/{Max}); retrying in {DelayMs}ms",
                        failures,
                        _dbMaxRetries,
                        (int)delay.TotalMilliseconds);
                }

                await Task.Delay(delay, ct);
            }
        }
    }

    /// <summary>
    /// Считает паузу перед повтором записи: 200 мс * 2^retryIndex с потолком 5 с,
    /// то есть 200, 400, 800, 1600, 3200 мс — около 6 с суммарного ожидания.
    /// </summary>
    /// <param name="retryIndex">Номер повтора, начиная с 0.</param>
    private static TimeSpan NextBackoff(int retryIndex)
    {
        var exponentialMs = RetryBaseDelay.TotalMilliseconds * Math.Pow(2.0, retryIndex);
        var cappedMs = Math.Min(exponentialMs, RetryMaxDelay.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(cappedMs);
    }

    /// <summary>
    /// Сливает остаток канала после его закрытия: собирает тики, пока канал не опустеет или
    /// не истечёт <see cref="PipelineOptions.DrainTimeoutSec"/> (собственный таймер, не токен хоста),
    /// и пишет финальный батч. По таймауту остаток учитывается как dropped и логируется ошибкой.
    /// </summary>
    /// <param name="batch">Батч, частично накопленный до остановки.</param>
    /// <returns>Число тиков, записанных финальным flush (0, если сливать было нечего или всё потеряно).</returns>
    private async Task<int> DrainAsync(List<Tick> batch)
    {
        using var drainCts = new CancellationTokenSource(_drainTimeout);
        var drainToken = drainCts.Token;

        try
        {
            while (await _channel.Reader.WaitToReadAsync(drainToken))
            {
                while (_channel.Reader.TryRead(out var tick))
                {
                    batch.Add(tick);
                }
            }
        }
        catch (OperationCanceledException) when (drainToken.IsCancellationRequested)
        {
            var remaining = batch.Count + _channel.Reader.Count;
            if (remaining > 0)
            {
                _metrics.AddDropped(remaining);
                _logger.LogError(
                    "Drain timed out after {TimeoutSec}s; dropped {Count} ticks",
                    (int)_drainTimeout.TotalSeconds,
                    remaining);
            }

            return 0;
        }

        if (batch.Count > 0)
        {
            return await FlushAsync(batch, drainToken);
        }

        return 0;
    }
}