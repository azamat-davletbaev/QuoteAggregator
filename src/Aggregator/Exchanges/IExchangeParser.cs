using Aggregator.Models;

namespace Aggregator.Exchanges;

/// <summary>
/// Turns one raw exchange message into a normalized <see cref="Tick"/>.
/// One implementation per exchange format; selected by keyed DI.
/// </summary>
public interface IExchangeParser
{
    /// <summary>
    /// Parses a single JSON message.
    /// </summary>
    /// <param name="json">Raw UTF-8 message (one websocket text frame).</param>
    /// <param name="source">Configured source name, copied into the tick as-is.</param>
    /// <param name="tick">Parsed tick when the method returns <c>true</c>; otherwise <c>default</c>.</param>
    /// <returns><c>true</c> on success, <c>false</c> on any malformed payload. Never throws.</returns>
    bool TryParse(ReadOnlySpan<byte> json, string source, out Tick tick);
}
