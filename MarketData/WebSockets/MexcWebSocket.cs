using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class MexcWebSocket : ExchangeWebSocketBase
{
    public MexcWebSocket(ILogger<MexcWebSocket> logger) : base(logger) { }

    public override string Name => "MEXC";

    protected override Uri GetWebSocketUri() =>
        new("wss://wbs.mexc.com/ws");

    protected override string BuildPingMessage() =>
        JsonSerializer.Serialize(new { method = "PING" });

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        var channels = symbols
            .Select(s => $"spot@public.kline.v3.api@{s}@Min1")
            .ToArray();

        return JsonSerializer.Serialize(new
        {
            method = "SUBSCRIPTION",
            @params = channels
        });
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("c", out var ch)) return null;
        var channel = ch.GetString() ?? "";
        if (!channel.StartsWith("spot@public.kline.v3.api@")) return null;

        var k = root.GetProperty("d").GetProperty("k");

        // Only emit completed candles
        if (k.TryGetProperty("x", out var closed) && !closed.GetBoolean()) return null;

        return new Candle
        {
            Symbol = root.GetProperty("s").GetString()!,
            OpenTime = DateTimeOffset.FromUnixTimeMilliseconds(k.GetProperty("t").GetInt64()).UtcDateTime,
            Open = decimal.Parse(k.GetProperty("o").GetString()!),
            High = decimal.Parse(k.GetProperty("h").GetString()!),
            Low = decimal.Parse(k.GetProperty("l").GetString()!),
            Close = decimal.Parse(k.GetProperty("c").GetString()!),
            Volume = decimal.Parse(k.GetProperty("v").GetString()!)
        };
    }
}
