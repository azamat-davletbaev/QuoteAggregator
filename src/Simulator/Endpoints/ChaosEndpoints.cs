namespace Simulator.Endpoints;

public static class ChaosEndpoints
{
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
