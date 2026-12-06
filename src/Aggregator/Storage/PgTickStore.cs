using Aggregator.Models;
using Npgsql;
using NpgsqlTypes;

namespace Aggregator.Storage;

/// <summary>
/// Writes batches with PostgreSQL binary COPY. Every call (including retries performed by
/// <see cref="BatchWriterService"/>) opens a fresh connection from the shared
/// <see cref="NpgsqlDataSource"/> and disposes it when done — a failed COPY never reuses a
/// connection. COPY is atomic per batch, so a failure leaves no partial rows behind.
/// </summary>
public sealed class PgTickStore(NpgsqlDataSource dataSource) : ITickStore
{
    private const string CopySql = "COPY ticks (source, ticker, price, volume, ts) FROM STDIN (FORMAT BINARY)";
    private const string SchemaResourceName = "Aggregator.Storage.schema.sql";

    private readonly NpgsqlDataSource _dataSource = dataSource;
    private readonly SemaphoreSlim _schemaGate = new(1, 1);
    private int _schemaEnsured;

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

    /// <summary>Applies schema.sql exactly once (idempotent CREATE IF NOT EXISTS).</summary>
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

    private static async Task<string> LoadSchemaAsync(CancellationToken ct)
    {
        await using var stream = typeof(PgTickStore).Assembly.GetManifestResourceStream(SchemaResourceName)
            ?? throw new InvalidOperationException($"Embedded resource '{SchemaResourceName}' not found.");
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync(ct);
    }
}
