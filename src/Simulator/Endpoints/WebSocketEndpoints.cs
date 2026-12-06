using System.Net.WebSockets;
using System.Text;

namespace Simulator.Endpoints;

public static class WebSocketEndpoints
{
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

            // Duplicates chaos: newly connected clients first receive the last 20 ticks
            // with their original timestamps, then live ticks (with random double-sends).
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

static class WsSession
{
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
            // Expected when the client disconnects or the host shuts down.
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "WebSocket send stopped for client {ClientId}", session.Id);
        }
    }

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
            // Expected when the client disconnects or the host shuts down.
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
