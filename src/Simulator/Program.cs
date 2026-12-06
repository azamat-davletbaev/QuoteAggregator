using Simulator;
using Simulator.Endpoints;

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
