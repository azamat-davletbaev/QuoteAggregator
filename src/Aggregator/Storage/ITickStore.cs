using Aggregator.Models;

namespace Aggregator.Storage;

/// <summary>
/// Persists a batch of ticks. Implementations must be atomic per batch: a failed write
/// leaves no partial rows behind (binary COPY gives this guarantee).
/// </summary>
public interface ITickStore
{
    Task WriteBatchAsync(IReadOnlyList<Tick> batch, CancellationToken ct);
}
