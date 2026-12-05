using System.Buffers;
using System.Net.WebSockets;
using System.Threading.Channels;
using Aggregator.Exchanges;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingest;

/// <summary>
/// One websocket session for a single source: connect, receive, reassemble, parse, dedup
/// and write ticks into the bounded channel. Idle timeout or server close throws so that
/// <see cref="SourceRunner"/> reconnects.
/// </summary>
public sealed class WebSocketSession
{
    private const int ReceiveChunkSize = 64 * 1024;

    private readonly string _sourceName;
    private readonly Uri _uri;
    private readonly IExchangeParser _parser;
    private readonly Deduplicator _deduplicator;
    private readonly Channel<Tick> _channel;
    private readonly SourceMetrics? _sourceMetrics;
    private readonly Metrics _metrics;
    private readonly TimeSpan _idleTimeout;
    private readonly ILogger _logger;

    private int _parseErrorCount;

    public WebSocketSession(
        string sourceName,
        Uri uri,
        IExchangeParser parser,
        Deduplicator deduplicator,
        Channel<Tick> channel,
        SourceMetrics? sourceMetrics,
        Metrics metrics,
        TimeSpan idleTimeout,
        ILogger logger)
    {
        _sourceName = sourceName;
        _uri = uri;
        _parser = parser;
        _deduplicator = deduplicator;
        _channel = channel;
        _sourceMetrics = sourceMetrics;
        _metrics = metrics;
        _idleTimeout = idleTimeout;
        _logger = logger;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        using var socket = new ClientWebSocket();

        await socket.ConnectAsync(_uri, cancellationToken);
        _sourceMetrics?.IncrementConnected();
        _logger.LogInformation("source '{Source}' connected to {Url}", _sourceName, _uri);

        try
        {
            await ReceiveLoop(socket, cancellationToken);
        }
        finally
        {
            if (socket.State is not WebSocketState.Closed and not WebSocketState.Aborted)
            {
                socket.Abort();
            }
        }
    }

    private async Task ReceiveLoop(ClientWebSocket socket, CancellationToken cancellationToken)
    {
        var receiveBuffer = new byte[ReceiveChunkSize];
        var messageBuffer = ArrayPool<byte>.Shared.Rent(ReceiveChunkSize);
        var messageLength = 0;

        try
        {
            while (true)
            {
                // Idle timeout applies ONLY around ReceiveAsync: backpressure from the
                // channel write must not be mistaken for a hung connection.
                using var idleCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                idleCts.CancelAfter(_idleTimeout);

                ValueWebSocketReceiveResult result;
                try
                {
                    result = await socket.ReceiveAsync(receiveBuffer.AsMemory(), idleCts.Token);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException($"source '{_sourceName}' idle for {_idleTimeout} — reconnecting.");
                }

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    throw new WebSocketException(
                        WebSocketError.ConnectionClosedPrematurely,
                        $"source '{_sourceName}' closed the connection.");
                }

                if (result.Count > 0)
                {
                    EnsureCapacity(ref messageBuffer, messageLength, result.Count);
                    receiveBuffer.AsSpan(0, result.Count).CopyTo(messageBuffer.AsSpan(messageLength));
                    messageLength += result.Count;
                }

                if (!result.EndOfMessage)
                {
                    continue;
                }

                if (messageLength > 0)
                {
                    await ProcessMessage(messageBuffer.AsMemory(0, messageLength), cancellationToken);
                    messageLength = 0;
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(messageBuffer);
        }
    }

    private static void EnsureCapacity(ref byte[] buffer, int currentLength, int additional)
    {
        var required = currentLength + additional;
        if (required <= buffer.Length)
        {
            return;
        }

        var newLength = buffer.Length;
        while (newLength < required)
        {
            newLength *= 2;
        }

        var bigger = ArrayPool<byte>.Shared.Rent(newLength);
        buffer.AsSpan(0, currentLength).CopyTo(bigger);
        ArrayPool<byte>.Shared.Return(buffer);
        buffer = bigger;
    }

    private async Task ProcessMessage(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        _sourceMetrics?.IncrementReceived();

        if (!_parser.TryParse(payload.Span, _sourceName, out var tick))
        {
            _sourceMetrics?.IncrementParseErrors();
            LogParseError();
            return;
        }

        if (!_deduplicator.TryAccept(tick))
        {
            _sourceMetrics?.IncrementDuplicates();
            return;
        }

        if (!_channel.Writer.TryWrite(tick))
        {
            while (!_channel.Writer.TryWrite(tick))
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (_channel.Reader.TryRead(out _))
                {
                    _metrics.AddDropped(1);
                }
                else
                {
                    await Task.Delay(1, cancellationToken);
                }
            }
        }
    }

    private void LogParseError()
    {
        // Rate-limit: log the first error and then every 1000th.
        var count = Interlocked.Increment(ref _parseErrorCount);
        if (count == 1 || count % 1000 == 0)
        {
            _logger.LogError("source '{Source}' parse error #{Count}", _sourceName, count);
        }
    }
}
