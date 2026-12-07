using Simulator;
using Simulator.Endpoints;

// Один бинарник запускается тремя процессами с разными --format/--port.
// Здесь поднимается Kestrel на выбранном порту, общее состояние фида (Random-walk цены,
// ring buffer последних тиков, флаг chaos) и фоновый генератор тиков; WebSocket и chaos
// эндпоинты навешиваются отдельными extension-методами.

if (!CliArgs.TryParse(args, out var options))
{
    return 1;
}

var state = new FeedState(TimeProvider.System);

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(kestrel => kestrel.ListenAnyIP(options.Port));
builder.Services.AddSingleton(options);
builder.Services.AddSingleton(state);
builder.Services.AddHostedService<FeedProducer>();

var app = builder.Build();
app.UseWebSockets();

app.MapWebSocketEndpoint();
app.MapChaosEndpoints();

app.Logger.LogInformation("Simulator {Format} listening on port {Port}, rate {Rate}/s", options.Format, options.Port, options.Rate);

app.Run();
return 0;