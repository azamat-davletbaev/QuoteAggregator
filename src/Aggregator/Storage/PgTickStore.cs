using Aggregator.Models;
using Npgsql;
using NpgsqlTypes;

namespace Aggregator.Storage;

/// <summary>
/// Пишет батчи в PostgreSQL через binary COPY. Каждый вызов (включая ретраи из
/// <see cref="BatchWriterService"/>) открывает свежее соединение из общего
/// <see cref="NpgsqlDataSource"/> и закрывает его по завершении — упавший COPY никогда не
/// переиспользует соединение. COPY атомарен для батча, поэтому частичных вставок не бывает.
/// </summary>
/// <remarks>
/// Схема (schema.sql, встроенный ресурс) применяется ровно один раз за процесс, лениво и
/// перед первым COPY; повторные вызовы проходят мимо блокировки по флагу
/// <c>_schemaEnsured</c>. Так таблица существует даже без init-скриптов контейнера Postgres.
/// </remarks>
public sealed class PgTickStore(NpgsqlDataSource dataSource) : ITickStore
{
    private const string CopySql = "COPY ticks (source, ticker, price, volume, ts) FROM STDIN (FORMAT BINARY)";
    private const string SchemaResourceName = "Aggregator.Storage.schema.sql";

    private readonly NpgsqlDataSource _dataSource = dataSource;
    private readonly SemaphoreSlim _schemaGate = new(1, 1);
    private int _schemaEnsured;

    /// <summary>
    /// Отправляет батч одной binary COPY-операцией: сначала (однократно) гарантирует схему,
    /// затем открывает соединение, пишет строки потоком и коммитит импорт.
    /// При ошибке исключение уходит вызывающему коду, который решает, повторять ли батч.
    /// </summary>
    /// <param name="batch">Тики для записи.</param>
    /// <param name="ct">Токен отмены операции.</param>
    /// <returns>Задача, завершающаяся после успешного коммита COPY.</returns>
    public async Task WriteBatchAsync(IReadOnlyList<Tick> batch, CancellationToken ct)
    {
        await EnsureSchemaOnceAsync(ct);

        await using var conn = _dataSource.CreateConnection();
        await conn.OpenAsync(ct);

        await using var writer = await conn.BeginBinaryImportAsync(CopySql, ct);
        foreach (var tick in batch)
        {
            await writer.StartRowAsync(ct);
            await writer.WriteAsync(tick.Source, NpgsqlDbType.Text, ct);
            await writer.WriteAsync(tick.Ticker, NpgsqlDbType.Text, ct);
            await writer.WriteAsync(tick.Price, NpgsqlDbType.Numeric, ct);
            await writer.WriteAsync(tick.Volume, NpgsqlDbType.Numeric, ct);
            await writer.WriteAsync(tick.Timestamp, NpgsqlDbType.TimestampTz, ct);
        }

        await writer.CompleteAsync(ct);
    }

    /// <summary>
    /// Применяет schema.sql ровно один раз за процесс (идемпотентный CREATE IF NOT EXISTS).
    /// Быстрый путь — чтение флага без блокировки; под семафором флаг проверяется повторно,
    /// чтобы параллельные писатели не выполнили скрипт дважды.
    /// </summary>
    /// <param name="ct">Токен отмены операции.</param>
    private async Task EnsureSchemaOnceAsync(CancellationToken ct)
    {
        if (Volatile.Read(ref _schemaEnsured) != 0)
        {
            return;
        }

        await _schemaGate.WaitAsync(ct);
        try
        {
            if (Volatile.Read(ref _schemaEnsured) != 0)
            {
                return;
            }

            var schema = await LoadSchemaAsync(ct);

            await using var conn = _dataSource.CreateConnection();
            await conn.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand(schema, conn);
            await cmd.ExecuteNonQueryAsync(ct);

            Volatile.Write(ref _schemaEnsured, 1);
        }
        finally
        {
            _schemaGate.Release();
        }
    }

    /// <summary>
    /// Читает встроенный в сборку ресурс schema.sql. Отсутствие ресурса — ошибка конфигурации
    /// сборки, поэтому бросается исключение, а не тихий пропуск.
    /// </summary>
    /// <param name="ct">Токен отмены чтения.</param>
    /// <returns>Текст SQL-скрипта создания схемы.</returns>
    private static async Task<string> LoadSchemaAsync(CancellationToken ct)
    {
        await using var stream = typeof(PgTickStore).Assembly.GetManifestResourceStream(SchemaResourceName)
            ?? throw new InvalidOperationException($"Embedded resource '{SchemaResourceName}' not found.");
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync(ct);
    }
}