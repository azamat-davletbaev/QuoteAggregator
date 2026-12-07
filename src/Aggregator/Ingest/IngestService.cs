using System.Threading.Channels;
using Aggregator.Exchanges;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingest;

/// <summary>
/// Владеет ограниченным каналом ingest-а и запускает по одному <see cref="SourceRunner"/>
/// на каждую настроенную биржу. Источники полностью изолированы друг от друга, поэтому
/// упавший фид не мешает остальным; когда все источники остановились, writer канала закрывается.
/// </summary>
public sealed class IngestService : BackgroundService
{
    private readonly IOptions<List<ExchangeOptions>> _exchanges;
    private readonly IOptions<PipelineOptions> _pipeline;
    private readonly IServiceProvider _services;
    private readonly Deduplicator _deduplicator;
    private readonly Metrics _metrics;
    private readonly ILoggerFactory _loggerFactory;

    /// <summary>
    /// Создаёт сервис и сразу создаёт канал с ёмкостью из
    /// <see cref="PipelineOptions.ChannelCapacity"/> (минимум 1 элемент).
    /// </summary>
    /// <param name="exchanges">Список бирж; по одной задаче на запись.</param>
    /// <param name="pipeline">Настройки конвейера: ёмкость канала, idle timeout.</param>
    /// <param name="services">Провайдер для получения keyed-парсера по имени из конфигурации.</param>
    /// <param name="deduplicator">Общий дедупликатор, в который пишут все сессии.</param>
    /// <param name="metrics">Счётчики, из которых источник берёт свой набор.</param>
    /// <param name="loggerFactory">Фабрика логгеров для сессий и runner-ов.</param>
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
            SingleReader = true,
            SingleWriter = false,
        });
    }

    /// <summary>
    /// Ограниченный канал конвейера, зарегистрированный в DI как singleton, чтобы
    /// <see cref="Storage.BatchWriterService"/> мог читать из него те же данные.
    /// </summary>
    public Channel<Tick> Channel { get; }

    /// <summary>
    /// Запускает по одному runner-у на биржу и ждёт их завершения. При штатной остановке
    /// хоста отмена считается нормальным выходом; в любом случае канал закрывается,
    /// чтобы writer увидел конец данных и сделал финальный flush.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки хоста, передаваемый всем источникам.</param>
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
            // Штатная остановка: источники были отменены.
        }
        finally
        {
            Channel.Writer.Complete();
        }
    }

    /// <summary>
    /// Собирает для одной биржи связку «парсер + сессия + runner» по конфигурации
    /// и крутит её до отмены: здесь и только здесь источник получает свой парсер из DI.
    /// </summary>
    /// <param name="exchange">Конфигурация биржи: имя, URL, ключ парсера.</param>
    /// <param name="cancellationToken">Токен остановки хоста.</param>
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
