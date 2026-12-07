namespace Simulator.Endpoints;

/// <summary>
/// HTTP-эндпоинты chaos на том же порту, что и WebSocket-фид: рвут соединения, дублируют тики
/// и «подвешивают» поток данных, чтобы проверять реконнект, дедупликацию и idle timeout агрегатора.
/// </summary>
public static class ChaosEndpoints
{
    /// <summary>
    /// Регистрирует POST /chaos/disconnect (обрывает все клиентские сокеты, агрегатор должен
    /// переподключиться), POST /chaos/duplicates?on=true (случайные двойные отправки и replay
    /// последних 20 тиков новым клиентам) и POST /chaos/hang?on=true (сокет открыт, данные не идут).
    /// </summary>
    /// <param name="app">Приложение, к которому добавляются маршруты.</param>
    /// <returns>То же приложение для цепочки вызовов.</returns>
    public static WebApplication MapChaosEndpoints(this WebApplication app)
    {
        app.MapPost("/chaos/disconnect", (FeedState feed) =>
        {
            foreach (var client in feed.Clients)
            {
                try
                {
                    client.Value.Socket.Abort();
                }
                catch (Exception ex)
                {
                    app.Logger.LogDebug(ex, "Failed to abort client {ClientId}", client.Key);
                }
            }

            return Results.Ok();
        });

        app.MapPost("/chaos/duplicates", (FeedState feed, bool? on) =>
        {
            feed.Duplicates = on ?? false;
            return Results.Ok();
        });

        app.MapPost("/chaos/hang", (FeedState feed, bool? on) =>
        {
            feed.Hang = on ?? false;
            return Results.Ok();
        });

        return app;
    }
}
