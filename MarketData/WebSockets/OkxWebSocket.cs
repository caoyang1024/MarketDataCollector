using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class OkxWebSocket : ExchangeWebSocketBase
{
    public OkxWebSocket(ILogger<OkxWebSocket> logger) : base(logger) { }

    public override string Name => "OKX";

    // candle channels are on the business endpoint, not public
    protected override Uri GetWebSocketUri() =>
        new("wss://ws.okx.com:8443/ws/v5/business");

    protected override string BuildPingMessage() => "ping";

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        var args = symbols.Select(s => new
        {
            channel = "candle1m",
            instId = s
        }).ToArray();

        return JsonSerializer.Serialize(new { op = "subscribe", args });
    }

    protected override Candle? ParseKlineMessage(string message)
    {
        // OKX sends "pong" as text response
        if (message == "pong") return null;

        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("data", out var data)) return null;
        if (!root.TryGetProperty("arg", out var arg)) return null;

        var instId = arg.GetProperty("instId").GetString()!;

        foreach (var arr in data.EnumerateArray())
        {
            var items = arr.EnumerateArray().ToList();
            // Format: [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]
            // confirm: "0" = incomplete, "1" = complete
            var confirm = items[^1].GetString();
            if (confirm != "1") continue;

            return new Candle
            {
                Symbol = instId,
                OpenTime = DateTimeOffset.FromUnixTimeMilliseconds(
                    long.Parse(items[0].GetString()!)).UtcDateTime,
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
