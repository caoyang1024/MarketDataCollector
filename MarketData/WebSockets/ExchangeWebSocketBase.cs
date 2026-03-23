using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public abstract class ExchangeWebSocketBase : IExchangeWebSocket
{
    protected readonly ILogger Logger;
    protected static readonly JsonSerializerOptions JsonOpts = new() { PropertyNameCaseInsensitive = true };

    protected ExchangeWebSocketBase(ILogger logger)
    {
        Logger = logger;
    }

    public abstract string Name { get; }
    public event Action<Candle>? OnCandle;

    protected abstract Uri GetWebSocketUri();
    protected abstract string BuildSubscribeMessage(IReadOnlyList<string> symbols);
    protected abstract Candle? ParseKlineMessage(string message);
    protected virtual TimeSpan PingInterval => TimeSpan.FromSeconds(20);
    protected virtual string? BuildPingMessage() => null;

    protected void EmitCandle(Candle candle)
    {
        candle.Exchange = Name;
        if (candle.NormalizedVolume == 0 && candle.Volume != 0)
            candle.NormalizedVolume = candle.Volume;
        OnCandle?.Invoke(candle);
    }

    public async Task RunAsync(IReadOnlyList<string> symbols, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await ConnectAndStreamAsync(symbols, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Logger.LogWarning(ex, "[{Exchange}] WebSocket disconnected, reconnecting in 5s...", Name);
                await Task.Delay(5000, ct);
            }
        }
    }

    private async Task ConnectAndStreamAsync(IReadOnlyList<string> symbols, CancellationToken ct)
    {
        using var ws = new ClientWebSocket();
        var uri = GetWebSocketUri();
        Logger.LogInformation("[{Exchange}] Connecting to {Uri}", Name, uri);
        await ws.ConnectAsync(uri, ct);
        Logger.LogInformation("[{Exchange}] Connected", Name);

        // Subscribe — some exchanges need one message per symbol (newline-separated)
        var subMsg = BuildSubscribeMessage(symbols);
        foreach (var msg in subMsg.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            await SendAsync(ws, msg, ct);
            await Task.Delay(100, ct); // Small delay between subscribes
        }
        Logger.LogInformation("[{Exchange}] Subscribed to {Count} symbols", Name, symbols.Count);

        // Read loop with periodic ping
        var buffer = new byte[16384];
        var pingMsg = BuildPingMessage();
        var lastPing = DateTime.UtcNow;

        while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            // Send ping if needed
            if (pingMsg != null && DateTime.UtcNow - lastPing > PingInterval)
            {
                await SendAsync(ws, pingMsg, ct);
                lastPing = DateTime.UtcNow;
            }

            var (messageBytes, messageType) = await ReceiveFullMessageAsync(ws, buffer, TimeSpan.FromSeconds(30), ct);
            if (messageBytes == null)
            {
                // Timeout — loop back to send ping
                continue;
            }
            if (messageType == WebSocketMessageType.Close)
            {
                Logger.LogWarning("[{Exchange}] WebSocket closed by server", Name);
                break;
            }

            if (messageType == WebSocketMessageType.Text)
            {
                var message = Encoding.UTF8.GetString(messageBytes);
                try
                {
                    var candle = ParseKlineMessage(message);
                    if (candle != null)
                    {
                        EmitCandle(candle);
                    }
                }
                catch (Exception ex)
                {
                    Logger.LogDebug(ex, "[{Exchange}] Failed to parse message: {Msg}",
                        Name, message.Length > 200 ? message[..200] : message);
                }
            }
        }
    }

    private static async Task SendAsync(ClientWebSocket ws, string message, CancellationToken ct)
    {
        var bytes = Encoding.UTF8.GetBytes(message);
        await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ct);
    }

    private static async Task<(byte[]?, WebSocketMessageType)> ReceiveFullMessageAsync(
        ClientWebSocket ws, byte[] buffer, TimeSpan timeout, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            using var ms = new MemoryStream();
            WebSocketReceiveResult result;
            do
            {
                result = await ws.ReceiveAsync(buffer, cts.Token);
                ms.Write(buffer, 0, result.Count);
            } while (!result.EndOfMessage);

            return (ms.ToArray(), result.MessageType);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return (null, WebSocketMessageType.Text); // Timeout
        }
    }
}
