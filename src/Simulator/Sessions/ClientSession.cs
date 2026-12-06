using System.Net.WebSockets;
using System.Threading.Channels;

namespace Simulator;

sealed class ClientSession(Guid id, WebSocket socket)
{
    public Guid Id { get; } = id;
    public WebSocket Socket { get; } = socket;
    public Channel<string> Outgoing { get; } = Channel.CreateUnbounded<string>();
}
