using System.Threading.Channels;
using Aggregator.Exchanges;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingest;

/// <summary>
/// Owns the bounded ingest <see cref="Channel{Tick}"/> and runs one <see cref="SourceRunner"/>
/// per configured exchange. Completes the channel writer once all sources have stopped.
/// </summary>
public sealed class IngestService : BackgroundService
{
    private readonly IOptions<List<ExchangeOptions>> _exchanges;
    private readonly IOptions<PipelineOptions> _pipeline;
    private readonly IServiceProvider _services;
    private readonly Deduplicator _deduplicator;
    private readonly Metrics _metrics;
    private readonly ILoggerFactory _loggerFactory;

    public IngestService(
        IOptions<List<ExchangeOptions>> exchanges,
        IOptions<PipelineOptions> pipeline,
        IServiceProvider services,
        Deduplicator deduplicator,
        Metrics metrics,
        ILoggerFactory loggerFactory)
    {
        _exchanges = exchanges;
        _pipeline = pipeline;
        _services = services;
        _deduplicator = deduplicator;
        _metrics = metrics;
        _loggerFactory = loggerFactory;

        var capacity = Math.Max(1, _pipeline.Value.ChannelCapacity);
        Channel = System.Threading.Channels.Channel.CreateBounded<Tick>(new BoundedChannelOptions(capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false,
        });
    }

    /// <summary>The bounded pipeline channel, registered as a singleton so the batch writer can read it.</summary>
    public Channel<Tick> Channel { get; }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var runners = new List<Task>();

        try
        {
            foreach (var exchange in _exchanges.Value)
            {
                runners.Add(RunSource(exchange, stoppingToken));
            }

            await Task.WhenAll(runners);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown: sources were cancelled.
        }
        finally
        {
            Channel.Writer.Complete();
        }
    }

    private async Task RunSource(ExchangeOptions exchange, CancellationToken cancellationToken)
    {
        var parser = _services.GetRequiredKeyedService<IExchangeParser>(exchange.Parser);
        var metrics = _metrics.Get(exchange.Name);
        var uri = new Uri(exchange.Url);

        var idleTimeout = TimeSpan.FromSeconds(Math.Max(1, _pipeline.Value.IdleTimeoutSec));

        var session = new WebSocketSession(
            exchange.Name,
            uri,
            parser,
            _deduplicator,
            Channel,
            metrics,
            _metrics,
            idleTimeout,
            _loggerFactory.CreateLogger<WebSocketSession>());

        var runner = new SourceRunner(
            exchange.Name,
            session.RunAsync,
            new BackoffOptions(),
            metrics,
            _loggerFactory.CreateLogger<SourceRunner>());

        await runner.RunAsync(cancellationToken);
    }
}
