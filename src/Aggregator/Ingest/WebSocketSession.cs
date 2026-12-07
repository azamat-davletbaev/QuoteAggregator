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
/// Одна WebSocket-сессия одного источника: подключается, принимает кадры, склеивает
/// фрагментированные сообщения, парсит их, отбрасывает дубликаты и складывает тики
/// в ограниченный канал. По idle timeout или закрытию сервером бросает исключение,
/// чтобы <see cref="SourceRunner"/> переподключился.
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
    private readonly TimeSpan _idleTimeout;
    private readonly ILogger _logger;

    private int _parseErrorCount;

    /// <summary>
    /// Создаёт сессию с уже разрешёнными зависимостями: конкретным парсером биржи,
    /// общим дедупликатором и каналом конвейера.
    /// </summary>
    /// <param name="sourceName">Имя источника для логов и метрик.</param>
    /// <param name="uri">Адрес WebSocket-фида.</param>
    /// <param name="parser">Парсер формата этой биржи.</param>
    /// <param name="deduplicator">Дедупликатор, отсекающий повторные тики.</param>
    /// <param name="channel">Ограниченный канал, в который пишутся принятые тики.</param>
    /// <param name="sourceMetrics">Счётчики источника; допускается <c>null</c>.</param>
    /// <param name="idleTimeout">Сколько ждать кадр, прежде чем считать соединение зависшим.</param>
    /// <param name="logger">Логгер сессии.</param>
    public WebSocketSession(
        string sourceName,
        Uri uri,
        IExchangeParser parser,
        Deduplicator deduplicator,
        Channel<Tick> channel,
        SourceMetrics? sourceMetrics,
        TimeSpan idleTimeout,
        ILogger logger)
    {
        _sourceName = sourceName;
        _uri = uri;
        _parser = parser;
        _deduplicator = deduplicator;
        _channel = channel;
        _sourceMetrics = sourceMetrics;
        _idleTimeout = idleTimeout;
        _logger = logger;
    }

    /// <summary>
    /// Подключается к фиду, считает подключение в метриках и принимает данные до обрыва.
    /// Сокет в любом случае закрывается через Abort, если он ещё не закрыт штатно, —
    /// так за собой не остаётся висящего соединения.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки хоста.</param>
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

    /// <summary>
    /// Читает сокет до ошибки и собирает сообщения из фрагментов, пока не придёт EndOfMessage.
    /// Idle timeout взводится только вокруг ReceiveAsync: блокировка на записи в канал из-за
    /// backpressure не должна выглядеть как зависшее соединение. Закрытие сервером или таймаут
    /// превращаются в исключение для верхнего уровня.
    /// </summary>
    /// <param name="socket">Уже подключённый клиентский сокет.</param>
    /// <param name="cancellationToken">Токен остановки хоста.</param>
    private async Task ReceiveLoop(ClientWebSocket socket, CancellationToken cancellationToken)
    {
        var receiveBuffer = new byte[ReceiveChunkSize];
        var messageBuffer = ArrayPool<byte>.Shared.Rent(ReceiveChunkSize);
        var messageLength = 0;

        try
        {
            while (true)
            {
                // Idle timeout взводится ТОЛЬКО вокруг ReceiveAsync: блокировка на записи в канал
                // из-за backpressure не должна выглядеть как зависшее соединение.
                using var idleCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                idleCts.CancelAfter(_idleTimeout);

                ValueWebSocketReceiveResult result;
                try
                {
                    result = await socket.ReceiveAsync(receiveBuffer.AsMemory(), idleCts.Token);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    // Сработал idle timeout, а не остановка хоста: превращаем это в исключение,
                    // чтобы SourceRunner переподключился к фиду.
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

    /// <summary>
    /// Убеждается, что в буфере сборки хватает места под очередной фрагмент, при необходимости
    /// берёт вдвое больший буфер из пула и возвращает старый. Работает с буфером из ArrayPool,
    /// поэтому вызывающий код обязан вернуть его в пул.
    /// </summary>
    /// <param name="buffer">Текущий буфер сборки сообщения.</param>
    /// <param name="currentLength">Сколько байт уже накоплено.</param>
    /// <param name="additional">Сколько байт прибавится на этом шаге.</param>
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

    /// <summary>
    /// Обрабатывает готовое сообщение: считает его принятым, парсит, отбрасывает дубликат
    /// или пишет тик в канал. Ошибка парсинга не фатальна — она лишь увеличивает счётчик.
    /// Запись в канал может ждать освобождения места (backpressure), отмена пробрасывается.
    /// </summary>
    /// <param name="payload">Собранное сообщение целиком.</param>
    /// <param name="cancellationToken">Токен остановки хоста.</param>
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

        await _channel.Writer.WriteAsync(tick, cancellationToken);
    }

    /// <summary>
    /// Логирует ошибку парсинга с ограничением частоты: первая ошибка и далее каждая тысячная,
    /// чтобы битый фид не забил лог, но факт проблемы был виден.
    /// </summary>
    private void LogParseError()
    {
        // Ограничение частоты логирования: первая ошибка и далее каждая тысячная.
        var count = Interlocked.Increment(ref _parseErrorCount);
        if (count == 1 || count % 1000 == 0)
        {
            _logger.LogError("source '{Source}' parse error #{Count}", _sourceName, count);
        }
    }
}
