using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class GateIOWebSocket : ExchangeWebSocketBase
{
    public GateIOWebSocket(ILogger<GateIOWebSocket> logger) : base(logger) { }

    public override string Name => "GateIO";

    protected override Uri GetWebSocketUri() =>
        new("wss://api.gateio.ws/ws/v4/");

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        // GateIO needs one subscribe message per symbol — newline-separated
        var msgs = symbols.Select(s => JsonSerializer.Serialize(new
        {
            channel = "spot.candlesticks",
            @event = "subscribe",
            payload = new[] { "1m", s }
        }));

        return string.Join("\n", msgs);
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("channel", out var ch)) return null;
        if (ch.GetString() != "spot.candlesticks") return null;
        if (!root.TryGetProperty("event", out var evt)) return null;
        if (evt.GetString() != "update") return null;

        var result = root.GetProperty("result");

        // Only emit completed candles (w = window closed)
        if (result.TryGetProperty("w", out var w) && !w.GetBoolean()) return null;

        // Extract symbol from "1m_PAXG_USDT" format
        var n = result.GetProperty("n").GetString()!;
        var symbol = n[(n.IndexOf('_') + 1)..];

        return new Candle
        {
            Symbol = symbol,
            OpenTime = DateTimeOffset.FromUnixTimeSeconds(long.Parse(result.GetProperty("t").GetString()!)).UtcDateTime,
            Open = decimal.Parse(result.GetProperty("o").GetString()!),
            High = decimal.Parse(result.GetProperty("h").GetString()!),
            Low = decimal.Parse(result.GetProperty("l").GetString()!),
            Close = decimal.Parse(result.GetProperty("c").GetString()!),
            Volume = decimal.Parse(result.GetProperty("v").GetString()!)
        };
    }
}
