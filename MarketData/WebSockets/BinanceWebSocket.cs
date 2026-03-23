using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class BinanceWebSocket : ExchangeWebSocketBase
{
    public BinanceWebSocket(ILogger<BinanceWebSocket> logger) : base(logger) { }

    public override string Name => "Binance";

    protected override Uri GetWebSocketUri() =>
        new("wss://stream.binance.com:9443/ws");

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        var streams = symbols
            .Select(s => $"{s.ToLowerInvariant()}@kline_1m")
            .ToArray();

        return JsonSerializer.Serialize(new
        {
            method = "SUBSCRIBE",
            @params = streams,
            id = 1
        });
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("e", out var eventType)) return null;
        if (eventType.GetString() != "kline") return null;

        var k = root.GetProperty("k");

        // Only emit completed candles
        if (!k.GetProperty("x").GetBoolean()) return null;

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
