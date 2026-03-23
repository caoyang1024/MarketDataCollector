using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class BybitWebSocket : ExchangeWebSocketBase
{
    public BybitWebSocket(ILogger<BybitWebSocket> logger) : base(logger) { }

    public override string Name => "Bybit";

    protected override Uri GetWebSocketUri() =>
        new("wss://stream.bybit.com/v5/public/spot");

    protected override string BuildPingMessage() =>
        JsonSerializer.Serialize(new { op = "ping" });

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        var args = symbols.Select(s => $"kline.1.{s}").ToArray();
        return JsonSerializer.Serialize(new { op = "subscribe", args });
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("topic", out var topic)) return null;
        var topicStr = topic.GetString()!;
        if (!topicStr.StartsWith("kline.")) return null;

        var symbol = topicStr.Split('.')[2];

        var data = root.GetProperty("data");
        foreach (var item in data.EnumerateArray())
        {
            // Only emit completed candles
            if (!item.GetProperty("confirm").GetBoolean()) continue;

            return new Candle
            {
                Symbol = symbol,
                OpenTime = DateTimeOffset.FromUnixTimeMilliseconds(
                    long.Parse(item.GetProperty("start").ToString())).UtcDateTime,
                Open = decimal.Parse(item.GetProperty("open").GetString()!),
                High = decimal.Parse(item.GetProperty("high").GetString()!),
                Low = decimal.Parse(item.GetProperty("low").GetString()!),
                Close = decimal.Parse(item.GetProperty("close").GetString()!),
                Volume = decimal.Parse(item.GetProperty("volume").GetString()!)
            };
        }

        return null;
    }
}
