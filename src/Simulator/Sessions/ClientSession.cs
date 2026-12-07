using System.Net.WebSockets;
using System.Threading.Channels;

namespace Simulator;

/// <summary>
/// Одна клиентская WebSocket-сессия: идентификатор, сокет и неограниченная очередь исходящих
/// JSON-сообщений, которую наполняет генератор и разгружает цикл отправки. Очередь на клиента
/// отделяет медленного получателя от общего темпа фида.
/// </summary>
sealed class ClientSession(Guid id, WebSocket socket)
{
    /// <summary>Уникальный идентификатор сессии; ключ в <see cref="FeedState.Clients"/>.</summary>
    public Guid Id { get; } = id;

    /// <summary>Сокет клиента; используется циклами отправки и приёма.</summary>
    public WebSocket Socket { get; } = socket;

    /// <summary>Очередь готовых JSON-сообщений: генератор пишет, цикл отправки читает по порядку.</summary>
    public Channel<string> Outgoing { get; } = Channel.CreateUnbounded<string>();
}
