using System.Net.WebSockets;
using System.Text;

namespace Simulator.Endpoints;

/// <summary>
/// WebSocket-эндпоинт /ws: принимает подключение, заводит <see cref="ClientSession"/>
/// и запускает для неё независимые циклы приёма и отправки. Обрыв клиента сервер не роняет.
/// </summary>
public static class WebSocketEndpoints
{
    /// <summary>
    /// Регистрирует GET /ws. При включённом chaos/duplicates новый клиент сначала получает
    /// последние 20 тиков с их исходными метками времени, затем живые данные. В любом случае
    /// (обрыв, закрытие, остановка хоста) сессия удаляется из состояния фида, сокет освобождается,
    /// а задача отправки дожидается завершения — висящих соединений не остаётся.
    /// </summary>
    /// <param name="app">Приложение, к которому добавляется маршрут.</param>
    /// <returns>То же приложение для цепочки вызовов.</returns>
    public static WebApplication MapWebSocketEndpoint(this WebApplication app)
    {
        app.MapGet("/ws", async (HttpContext context, FeedState feed, IHostApplicationLifetime lifetime) =>
        {
            if (!context.WebSockets.IsWebSocketRequest)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            WebSocket socket;
            try
            {
                socket = await context.WebSockets.AcceptWebSocketAsync();
            }
            catch (Exception ex)
            {
                app.Logger.LogDebug(ex, "WebSocket accept failed");
                return;
            }

            var session = new ClientSession(Guid.NewGuid(), socket);

            // Chaos/duplicates: новый клиент сначала получает последние 20 тиков
            // с их исходными метками времени, затем живые тики (со случайными дублями).
            if (feed.Duplicates)
            {
                foreach (var json in feed.SnapshotRing())
                {
                    session.Outgoing.Writer.TryWrite(json);
                }
            }

            feed.Clients[session.Id] = session;

            using var sessionCts = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted, lifetime.ApplicationStopping);
            var sendTask = WsSession.SendLoopAsync(session, sessionCts.Token, app.Logger);

            try
            {
                await WsSession.ReceiveLoopAsync(session, sessionCts, app.Logger);
            }
            finally
            {
                sessionCts.Cancel();
                feed.Clients.TryRemove(session.Id, out _);
                session.Socket.Dispose();
                await sendTask;
            }
        });

        return app;
    }
}

/// <summary>
/// Циклы обмена одного клиента: один читает входящие кадры (нужен в основном для корректного
/// закрытия), второй последовательно отправляет JSON из очереди сессии в сокет.
/// </summary>
static class WsSession
{
    /// <summary>
    /// Отправляет всё, что генератор положил в очередь клиента, одним текстовым кадром на сообщение.
    /// Отмена (обрыв клиента или остановка хоста) — ожидаемое завершение; прочие ошибки
    /// логируются на уровне Debug и просто останавливают отправку.
    /// </summary>
    /// <param name="session">Сессия клиента с очередью исходящих сообщений.</param>
    /// <param name="token">Токен сессии, отменяемый при обрыве или остановке.</param>
    /// <param name="logger">Логгер приложения.</param>
    public static async Task SendLoopAsync(ClientSession session, CancellationToken token, ILogger logger)
    {
        try
        {
            await foreach (var json in session.Outgoing.Reader.ReadAllAsync(token))
            {
                var bytes = Encoding.UTF8.GetBytes(json);
                await session.Socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, token);
            }
        }
        catch (OperationCanceledException)
        {
            // Ожидаемо: клиент отключился или хост остановился.
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "WebSocket send stopped for client {ClientId}", session.Id);
        }
    }

    /// <summary>
    /// Читает входящие кадры до закрытия клиентом; на Close отвечает рукопожатием с таймаутом 2 с
    /// и выходит. В любом случае по завершении отменяет токен сессии, чтобы остановить отправку.
    /// </summary>
    /// <param name="session">Сессия клиента.</param>
    /// <param name="sessionCts">Источник токена сессии, который отменяется при выходе.</param>
    /// <param name="logger">Логгер приложения.</param>
    public static async Task ReceiveLoopAsync(ClientSession session, CancellationTokenSource sessionCts, ILogger logger)
    {
        var buffer = new byte[1024];
        try
        {
            while (session.Socket.State == WebSocketState.Open)
            {
                var result = await session.Socket.ReceiveAsync(new ArraySegment<byte>(buffer), sessionCts.Token);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    try
                    {
                        using var closeCts = CancellationTokenSource.CreateLinkedTokenSource(sessionCts.Token);
                        closeCts.CancelAfter(TimeSpan.FromSeconds(2));
                        await session.Socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "closed", closeCts.Token);
                    }
                    catch (Exception ex)
                    {
                        logger.LogDebug(ex, "WebSocket close handshake failed for client {ClientId}", session.Id);
                    }

                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Ожидаемо: клиент отключился или хост остановился.
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "WebSocket receive stopped for client {ClientId}", session.Id);
        }
        finally
        {
            sessionCts.Cancel();
        }
    }
}
