using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net.WebSockets;
using System.Text;
using System.Threading.Channels;

FeedFormat? format = null;
int? port = null;
var rate = 300;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--format" when i + 1 < args.Length:
            format = args[++i].ToLowerInvariant() switch
            {
                "alpha" => FeedFormat.Alpha,
                "beta" => FeedFormat.Beta,
                "gamma" => FeedFormat.Gamma,
                _ => null
            };
            break;

        case "--port" when i + 1 < args.Length:
            if (int.TryParse(args[++i], out var p))
            {
                port = p;
            }
            break;

        case "--rate" when i + 1 < args.Length:
            if (int.TryParse(args[++i], out var r))
            {
                rate = r;
            }
            break;
    }
}

if (format is null || port is not { } listenPort || listenPort is < 1 or > 65535 || rate < 1)
{
    Console.Error.WriteLine("Usage: Simulator --format alpha|beta|gamma --port 9001 [--rate 300]");
    return 1;
}

var options = new FeedOptions(format.Value, listenPort, rate);
var state = new FeedState(TimeProvider.System);

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(kestrel => kestrel.ListenAnyIP(options.Port));
builder.Services.AddSingleton(options);
builder.Services.AddSingleton(state);
builder.Services.AddHostedService<FeedProducer>();

var app = builder.Build();
app.UseWebSockets();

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

app.Logger.LogInformation("Simulator {Format} listening on port {Port}, rate {Rate}/s", options.Format, options.Port, options.Rate);

app.Run();
return 0;

enum FeedFormat
{
    Alpha,
    Beta,
    Gamma
}

sealed record FeedOptions(FeedFormat Format, int Port, int Rate);

readonly record struct TickInfo(string Ticker, decimal Price, decimal Volume, DateTimeOffset Timestamp);

sealed class ClientSession(Guid id, WebSocket socket)
{
    public Guid Id { get; } = id;
    public WebSocket Socket { get; } = socket;
    public Channel<string> Outgoing { get; } = Channel.CreateUnbounded<string>();
}

sealed class FeedState(TimeProvider timeProvider)
{
    private readonly object _gate = new();
    private readonly string[] _tickers = new[] { "BTCUSD", "ETHUSD", "EURUSD" };
    private readonly decimal[] _prices = new[] { 43000m, 3000m, 1.08m };
    private readonly string[] _ring = new string[20];
    private int _head;
    private int _count;
    private int _index;
    private int _duplicates;
    private int _hang;

    public ConcurrentDictionary<Guid, ClientSession> Clients { get; } = new();

    public bool Duplicates
    {
        get => Volatile.Read(ref _duplicates) != 0;
        set => Volatile.Write(ref _duplicates, value ? 1 : 0);
    }

    public bool Hang
    {
        get => Volatile.Read(ref _hang) != 0;
        set => Volatile.Write(ref _hang, value ? 1 : 0);
    }

    public TickInfo NextTick()
    {
        lock (_gate)
        {
            var i = _index;
            _index = (_index + 1) % _tickers.Length;

            var drift = (decimal)((Random.Shared.NextDouble() - 0.5) * 0.002);
            var scale = _tickers[i] == "EURUSD" ? 5 : 2;
            var price = Math.Round(_prices[i] * (1m + drift), scale, MidpointRounding.AwayFromZero);
            if (price <= 0m)
            {
                price = 0.01m;
            }
            _prices[i] = price;

            var volume = Math.Round(0.01m + (decimal)Random.Shared.NextDouble() * 0.99m, 2, MidpointRounding.AwayFromZero);
            return new TickInfo(_tickers[i], price, volume, timeProvider.GetUtcNow());
        }
    }

    public void Remember(string json)
    {
        lock (_gate)
        {
            _ring[_head] = json;
            _head = (_head + 1) % _ring.Length;
            if (_count < _ring.Length)
            {
                _count++;
            }
        }
    }

    public string[] SnapshotRing()
    {
        lock (_gate)
        {
            var snapshot = new string[_count];
            var start = (_head - _count + _ring.Length) % _ring.Length;
            for (var i = 0; i < _count; i++)
            {
                snapshot[i] = _ring[(start + i) % _ring.Length];
            }

            return snapshot;
        }
    }
}

sealed class FeedProducer(FeedState state, FeedOptions options) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var ticksPerTimestamp = (double)options.Rate / Stopwatch.Frequency;
        var previous = Stopwatch.GetTimestamp();
        double due = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            var now = Stopwatch.GetTimestamp();
            due += (now - previous) * ticksPerTimestamp;
            previous = now;

            if (state.Hang)
            {
                // Stop sending but keep the socket open. Discard any accrued
                // demand so lifting the hang does not emit a catch-up burst.
                due = 0;
            }
            else
            {
                while (due >= 1.0)
                {
                    due -= 1.0;

                    var tick = state.NextTick();
                    var json = SimFormat.Tick(options.Format, tick.Ticker, tick.Price, tick.Volume, tick.Timestamp);

                    state.Remember(json);
                    Broadcast(json);

                    if (state.Duplicates && Random.Shared.NextDouble() < 0.10)
                    {
                        Broadcast(json);
                    }
                }
            }

            await Task.Delay(10, stoppingToken);
        }
    }

    private void Broadcast(string json)
    {
        foreach (var client in state.Clients)
        {
            client.Value.Outgoing.Writer.TryWrite(json);
        }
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

static class SimFormat
{
    public static string Tick(FeedFormat format, string ticker, decimal price, decimal volume, DateTimeOffset timestamp)
    {
        switch (format)
        {
            case FeedFormat.Alpha:
            {
                var priceText = price.ToString("0.00######", CultureInfo.InvariantCulture);
                var qtyText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                return $"{{\"symbol\":\"{ticker}\",\"price\":\"{priceText}\",\"qty\":{qtyText},\"ts\":{timestamp.ToUnixTimeMilliseconds()}}}";
            }

            case FeedFormat.Beta:
            {
                var symbol = WithSeparator(ticker, '-');
                var priceText = price.ToString("0.########", CultureInfo.InvariantCulture);
                var volumeText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                var timeText = timestamp.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
                return $"{{\"s\":\"{symbol}\",\"p\":{priceText},\"v\":\"{volumeText}\",\"t\":\"{timeText}\"}}";
            }

            case FeedFormat.Gamma:
            {
                var pair = WithSeparator(ticker, '/');
                var lastText = price.ToString("0.########", CultureInfo.InvariantCulture);
                var sizeText = volume.ToString("0.########", CultureInfo.InvariantCulture);
                var timeText = (timestamp.ToUnixTimeMilliseconds() / 1000.0).ToString("0.000", CultureInfo.InvariantCulture);
                return $"{{\"e\":\"trade\",\"data\":{{\"pair\":\"{pair}\",\"last\":{lastText},\"size\":{sizeText},\"time\":{timeText}}}}}";
            }

            default:
                throw new ArgumentOutOfRangeException(nameof(format), format, null);
        }
    }

    private static string WithSeparator(string ticker, char separator)
    {
        return ticker.Length == 6
            ? $"{ticker[..3]}{separator}{ticker[3..]}"
            : ticker;
    }
}
