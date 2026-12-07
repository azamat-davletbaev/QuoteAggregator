using System.Threading.Channels;
using Aggregator.Exchanges;
using Aggregator.Ingest;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Aggregator.Storage;
using Microsoft.Extensions.Options;
using Npgsql;

// Точка сборки конвейера: alpha/beta/gamma -> канал -> COPY в PostgreSQL.
// Здесь только регистрация зависимостей; вся логика лежит в сервисах.
// Порядок hosted-сервисов важен: BatchWriterService стартует первым и останавливается
// последним, чтобы после отмены источников он успел слить канал до закрытия.
// ShutdownTimeout выставляется на DrainTimeoutSec + 5 с, иначе хост может убить
// writer раньше, чем закончится финальный flush.

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOptions<PipelineOptions>()
    .BindConfiguration(PipelineOptions.SectionName);
builder.Services.AddOptions<List<ExchangeOptions>>()
    .BindConfiguration(ExchangeOptions.SectionName);

var pipeline = builder.Configuration.GetSection(PipelineOptions.SectionName).Get<PipelineOptions>()
    ?? new PipelineOptions();
builder.Services.Configure<HostOptions>(opts =>
    opts.ShutdownTimeout = TimeSpan.FromSeconds(Math.Max(1, pipeline.DrainTimeoutSec) + 5));

builder.Services.AddSingleton(TimeProvider.System);

builder.Services.AddSingleton(sp =>
{
    var connectionString = sp.GetRequiredService<IConfiguration>().GetConnectionString("Postgres")
        ?? throw new InvalidOperationException("Connection string 'Postgres' is not configured.");
    return NpgsqlDataSource.Create(connectionString);
});

builder.Services.AddSingleton(sp =>
{
    var exchanges = sp.GetRequiredService<IOptions<List<ExchangeOptions>>>().Value;
    return new Metrics(exchanges.Select(static e => e.Name));
});

builder.Services.AddSingleton<Deduplicator>();
builder.Services.AddSingleton<ITickStore, PgTickStore>();

builder.Services.AddKeyedSingleton<IExchangeParser, AlphaParser>("alpha");
builder.Services.AddKeyedSingleton<IExchangeParser, BetaParser>("beta");
builder.Services.AddKeyedSingleton<IExchangeParser, GammaParser>("gamma");

builder.Services.AddSingleton<IngestService>();
builder.Services.AddSingleton<Channel<Tick>>(sp => sp.GetRequiredService<IngestService>().Channel);
builder.Services.AddSingleton<BatchWriterService>();

builder.Services.AddHostedService(sp => sp.GetRequiredService<BatchWriterService>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<IngestService>());

builder.Services.AddHostedService<DedupEvictor>();
builder.Services.AddHostedService(sp =>
{
    var channel = sp.GetRequiredService<IngestService>().Channel;
    var pipeline = sp.GetRequiredService<IOptions<PipelineOptions>>().Value;
    return new MetricsReporter(
        sp.GetRequiredService<Metrics>(),
        () => channel.Reader.Count,
        Math.Max(1, pipeline.ChannelCapacity),
        sp.GetRequiredService<ILogger<MetricsReporter>>());
});

var host = builder.Build();
host.Run();