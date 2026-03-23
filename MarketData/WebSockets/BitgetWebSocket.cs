using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class BitgetWebSocket : ExchangeWebSocketBase
{
    public BitgetWebSocket(ILogger<BitgetWebSocket> logger) : base(logger) { }

    public override string Name => "Bitget";

    protected override Uri GetWebSocketUri() =>
        new("wss://ws.bitget.com/v2/ws/public");

    protected override string BuildPingMessage() => "ping";

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        var args = symbols.Select(s => new
        {
            instType = "SPOT",
            channel = "candle1m",
            instId = s
        }).ToArray();

        return JsonSerializer.Serialize(new { op = "subscribe", args });
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        if (message == "pong") return null;

        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("data", out var data)) return null;
        if (!root.TryGetProperty("arg", out var arg)) return null;

        var instId = arg.GetProperty("instId").GetString()!;

        foreach (var arr in data.EnumerateArray())
        {
            var items = arr.EnumerateArray().ToList();
            // Format: [ts, open, high, low, close, baseVol, quoteVol, confirm]
            // confirm: "0" = incomplete, "1" = complete
            if (items.Count >= 8 && items[^1].GetString() != "1") continue;

            return new Candle
            {
                Symbol = instId,
                OpenTime = DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(items[0].GetString()!)).UtcDateTime,
                Open = decimal.Parse(items[1].GetString()!),
                High = decimal.Parse(items[2].GetString()!),
                Low = decimal.Parse(items[3].GetString()!),
                Close = decimal.Parse(items[4].GetString()!),
                Volume = decimal.Parse(items[5].GetString()!)
            };
        }

        return null;
    }
}
