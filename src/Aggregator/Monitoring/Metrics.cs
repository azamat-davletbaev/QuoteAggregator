namespace Aggregator.Monitoring;

/// <summary>
/// Счётчики конвейера без блокировок. Счётчики по источникам создаются заранее по списку
/// настроенных имён; для неизвестного источника метрики не выдаются. Все обновления идут
/// через Interlocked, поэтому инкременты из разных потоков не теряются и не требуют lock-ов.
/// </summary>
public sealed class Metrics
{
    private readonly SourceMetrics[] _sources;
    private readonly Dictionary<string, SourceMetrics> _bySource;
    private long _written;
    private long _dropped;
    private long _batchFailures;

    /// <summary>
    /// Создаёт наборы счётчиков для перечисленных источников; пустые имена пропускаются,
    /// чтобы дефект конфигурации не превратился в счётчик без имени.
    /// </summary>
    /// <param name="sourceNames">Имена источников из конфигурации.</param>
    public Metrics(IEnumerable<string> sourceNames)
    {
        var bySource = new Dictionary<string, SourceMetrics>(StringComparer.Ordinal);
        var sources = new List<SourceMetrics>();
        foreach (var name in sourceNames)
        {
            if (string.IsNullOrEmpty(name))
            {
                continue;
            }

            var metrics = new SourceMetrics(name);
            bySource[name] = metrics;
            sources.Add(metrics);
        }

        _bySource = bySource;
        _sources = sources.ToArray();
    }

    /// <summary>
    /// Счётчики конкретного источника или <c>null</c>, если источник не был настроен —
    /// вызывающий код должен уметь работать без метрик.
    /// </summary>
    /// <param name="source">Имя источника.</param>
    public SourceMetrics? Get(string source) =>
        _bySource.TryGetValue(source, out var metrics) ? metrics : null;

    /// <summary>Добавляет к счётчику успешно записанных в БД тиков.</summary>
    /// <param name="count">Сколько тиков записано одним батчем.</param>
    public void AddWritten(long count) => Interlocked.Add(ref _written, count);

    /// <summary>Добавляет к счётчику потерянных тиков (исчерпаны ретраи или истёк слив канала).</summary>
    /// <param name="count">Сколько тиков потеряно.</param>
    public void AddDropped(long count) => Interlocked.Add(ref _dropped, count);

    /// <summary>Считает очередную неудачную попытку записи батча.</summary>
    public void IncrementBatchFailures() => Interlocked.Increment(ref _batchFailures);

    /// <summary>
    /// Отдаёт неизменяемый снимок всех счётчиков на текущий момент, пригодный для логирования
    /// без риска увидеть значения, изменившиеся посреди чтения.
    /// </summary>
    public MetricsSnapshot Snapshot()
    {
        var sources = new SourceSnapshot[_sources.Length];
        for (var i = 0; i < _sources.Length; i++)
        {
            sources[i] = _sources[i].Snapshot();
        }

        return new MetricsSnapshot(
            sources,
            Interlocked.Read(ref _written),
            Interlocked.Read(ref _dropped),
            Interlocked.Read(ref _batchFailures));
    }
}

/// <summary>
/// Счётчики одного источника: сколько сообщений принято, сколько оказалось дубликатами,
/// сколько не удалось распарсить, сколько было переподключений и подключений.
/// Значения меняются через Interlocked, поэтому читать их можно из любого потока.
/// </summary>
public sealed class SourceMetrics
{
    private long _received;
    private long _duplicates;
    private long _parseErrors;
    private long _reconnects;
    private long _connected;

    /// <summary>
    /// Создаёт набор счётчиков для источника.
    /// </summary>
    /// <param name="source">Имя источника, попадающее в логи и снимки метрик.</param>
    public SourceMetrics(string source)
    {
        Source = source;
    }

    /// <summary>Имя источника.</summary>
    public string Source { get; }

    /// <summary>Считает сообщение, полученное из сокета (до парсинга).</summary>
    public void IncrementReceived() => Interlocked.Increment(ref _received);

    /// <summary>Считает тик, отброшенный дедупликатором как повтор.</summary>
    public void IncrementDuplicates() => Interlocked.Increment(ref _duplicates);

    /// <summary>Считает кадр, который парсер не смог разобрать.</summary>
    public void IncrementParseErrors() => Interlocked.Increment(ref _parseErrors);

    /// <summary>Считает переподключение после обрыва или idle timeout.</summary>
    public void IncrementReconnects() => Interlocked.Increment(ref _reconnects);

    /// <summary>Считает успешное установление соединения.</summary>
    public void IncrementConnected() => Interlocked.Increment(ref _connected);

    /// <summary>Отдаёт неизменяемый снимок счётчиков этого источника.</summary>
    public SourceSnapshot Snapshot() =>
        new(
            Source,
            Interlocked.Read(ref _received),
            Interlocked.Read(ref _duplicates),
            Interlocked.Read(ref _parseErrors),
            Interlocked.Read(ref _reconnects),
            Interlocked.Read(ref _connected));
}

/// <summary>
/// Снимок счётчиков одного источника на некоторый момент; используется при логировании метрик.
/// </summary>
/// <param name="Source">Имя источника.</param>
/// <param name="Received">Получено сообщений.</param>
/// <param name="Duplicates">Отброшено как дубликаты.</param>
/// <param name="ParseErrors">Ошибок парсинга.</param>
/// <param name="Reconnects">Переподключений.</param>
/// <param name="Connected">Успешных подключений.</param>
public sealed record SourceSnapshot(
    string Source,
    long Received,
    long Duplicates,
    long ParseErrors,
    long Reconnects,
    long Connected);

/// <summary>
/// Снимок всех метрик конвейера: счётчики источников плюс глобальные written/dropped/batchFailures.
/// </summary>
/// <param name="Sources">Счётчики по каждому источнику.</param>
/// <param name="Written">Записано тиков в БД.</param>
/// <param name="Dropped">Потеряно тиков.</param>
/// <param name="BatchFailures">Неудачных попыток записи батча.</param>
public sealed record MetricsSnapshot(
    IReadOnlyList<SourceSnapshot> Sources,
    long Written,
    long Dropped,
    long BatchFailures);
