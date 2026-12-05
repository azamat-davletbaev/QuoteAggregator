using Aggregator.Monitoring;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingest;

/// <summary>
/// Runs one source session forever, reconnecting with capped exponential backoff and jitter.
/// The session is a <see cref="Func{CancellationToken, Task}"/> so it is testable without sockets.
/// </summary>
public sealed class SourceRunner
{
    private readonly string _sourceName;
    private readonly Func<CancellationToken, Task> _session;
    private readonly BackoffOptions _backoff;
    private readonly SourceMetrics? _metrics;
    private readonly ILogger _logger;
    private readonly Random _random;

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
                // Cancellation (shutdown) is the only silent exit; propagate to the host.
                throw;
            }
            catch (Exception ex)
            {
                error = ex;
                _logger.LogError(ex, "source '{Source}' error: {Message}", _sourceName, ex.Message);
            }

            // A session that received at least one message was healthy; reset the backoff
            // so a brief outage does not climb to the cap.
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

    private long ReadReceived() => _metrics?.Snapshot().Received ?? 0;

    private TimeSpan NextDelay(int attempt)
    {
        // Capped exponential: initial * 2^attempt, then full jitter in [0, capped].
        var exponent = Math.Min(attempt, 40);
        var exponentialMs = _backoff.InitialDelay.TotalMilliseconds * Math.Pow(2.0, exponent);
        var cappedMs = Math.Min(exponentialMs, _backoff.MaxDelay.TotalMilliseconds);
        var jitteredMs = cappedMs * _random.NextDouble();
        return TimeSpan.FromMilliseconds(jitteredMs);
    }
}
