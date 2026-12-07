using System.Threading.Channels;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Microsoft.Extensions.Options;

namespace Aggregator.Storage;

/// <summary>
/// Single consumer of the ingest channel. Accumulates ticks and flushes a batch when it
/// reaches <see cref="PipelineOptions.BatchSize"/> or when
/// <see cref="PipelineOptions.FlushIntervalMs"/> elapses since the batch's first item.
/// Failed writes are retried (200ms * 2^n, capped at 5s) up to
/// <see cref="PipelineOptions.DbMaxRetries"/>; while a batch is retrying the reader keeps
/// consuming the channel, so the consumer never stalls. On channel completion the remaining
/// items are drained and flushed, bounded by <see cref="PipelineOptions.DrainTimeoutSec"/>.
/// </summary>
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
                // Host stopping: fall through to the bounded drain below.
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

    private enum ReadSignal
    {
        ItemAvailable,
        FlushInterval,
        Completed,
    }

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
            return ReadSignal.FlushInterval;
        }
    }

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

    private static TimeSpan NextBackoff(int retryIndex)
    {
        var exponentialMs = RetryBaseDelay.TotalMilliseconds * Math.Pow(2.0, retryIndex);
        var cappedMs = Math.Min(exponentialMs, RetryMaxDelay.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(cappedMs);
    }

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