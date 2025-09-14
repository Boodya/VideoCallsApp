using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace PrivateVideoCalls.Services;

/// <summary>
/// Simple in-memory multi-room WebSocket relay for tunnelling arbitrary text + binary media messages.
/// NOT production ready (no auth, quotas, resilience or persistence).
/// </summary>
public class CallRelayService
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, WebSocket>> _rooms = new(StringComparer.OrdinalIgnoreCase);

    public async Task HandleAsync(HttpContext context)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = 400;
            return;
        }

        var callId = context.Request.Query["callId"].ToString();
        var participantId = context.Request.Query["participantId"].ToString();
        if (string.IsNullOrWhiteSpace(callId) || string.IsNullOrWhiteSpace(participantId))
        {
            context.Response.StatusCode = 400;
            return;
        }

        var ws = await context.WebSockets.AcceptWebSocketAsync();

        var participants = _rooms.GetOrAdd(callId, _ => new ConcurrentDictionary<string, WebSocket>());
        participants[participantId] = ws;

        await BroadcastTextAsync(callId, participantId, JsonSerializer.Serialize(new { type = "participant-joined", participantId }), context.RequestAborted);

        var buffer = new byte[64 * 1024];
        try
        {
            while (ws.State == WebSocketState.Open && !context.RequestAborted.IsCancellationRequested)
            {
                var result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), context.RequestAborted);
                if (result.MessageType == WebSocketMessageType.Close) break;

                if (result.MessageType == WebSocketMessageType.Text)
                {
                    var sb = new StringBuilder();
                    sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
                    while (!result.EndOfMessage)
                    {
                        result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), context.RequestAborted);
                        sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
                    }
                    var msg = sb.ToString();
                    if (IsLikelyJson(msg))
                    {
                        try
                        {
                            using var doc = JsonDocument.Parse(msg);
                            if (doc.RootElement.TryGetProperty("type", out var typeEl))
                            {
                                var t = typeEl.GetString();
                                switch (t)
                                {
                                    case "ping":
                                        await ws.SendAsync(Encoding.UTF8.GetBytes("{\"type\":\"pong\"}"), WebSocketMessageType.Text, true, context.RequestAborted);
                                        continue;
                                    case "media":
                                    case "control":
                                    case "chat":
                                    case "participant-ready":
                                        await BroadcastTextAsync(callId, participantId, msg, context.RequestAborted);
                                        break;
                                }
                            }
                        }
                        catch { }
                    }
                }
                else if (result.MessageType == WebSocketMessageType.Binary)
                {
                    using var ms = new MemoryStream();
                    ms.Write(buffer, 0, result.Count);
                    while (!result.EndOfMessage)
                    {
                        result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), context.RequestAborted);
                        ms.Write(buffer, 0, result.Count);
                    }
                    await BroadcastBinaryAsync(callId, participantId, ms.ToArray(), context.RequestAborted);
                }
            }
        }
        catch { }
        finally
        {
            if (_rooms.TryGetValue(callId, out var set))
            {
                set.TryRemove(participantId, out _);
                if (set.IsEmpty)
                {
                    _rooms.TryRemove(callId, out _);
                }
            }
            try
            {
                if (ws.State != WebSocketState.Closed && ws.State != WebSocketState.Aborted)
                {
                    await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "closing", CancellationToken.None);
                }
            }
            catch { }

            await BroadcastTextAsync(callId, participantId, JsonSerializer.Serialize(new { type = "participant-left", participantId }), CancellationToken.None);
        }
    }

    private static bool IsLikelyJson(string text) => text.Length > 1 && text[0] == '{' && text[^1] == '}';

    private async Task BroadcastTextAsync(string callId, string fromId, string message, CancellationToken ct)
    {
        if (!_rooms.TryGetValue(callId, out var participants)) return;
        var bytes = Encoding.UTF8.GetBytes(message);
        foreach (var kvp in participants)
        {
            if (kvp.Key == fromId) continue;
            var ws = kvp.Value;
            if (ws.State == WebSocketState.Open)
            {
                try { await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ct); } catch { }
            }
        }
    }

    private async Task BroadcastBinaryAsync(string callId, string fromId, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        if (!_rooms.TryGetValue(callId, out var participants)) return;
        foreach (var kvp in participants)
        {
            if (kvp.Key == fromId) continue;
            var ws = kvp.Value;
            if (ws.State == WebSocketState.Open)
            {
                try { await ws.SendAsync(payload, WebSocketMessageType.Binary, true, ct); } catch { }
            }
        }
    }
}
