using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.WebSockets;

public class CoinbaseWebSocket : ExchangeWebSocketBase
{
    public CoinbaseWebSocket(ILogger<CoinbaseWebSocket> logger) : base(logger) { }

    public override string Name => "Coinbase";

    protected override Uri GetWebSocketUri() =>
        new("wss://ws-feed.exchange.coinbase.com");

    protected override string BuildSubscribeMessage(IReadOnlyList<string> symbols)
    {
        return JsonSerializer.Serialize(new
        {
            type = "subscribe",
            product_ids = symbols.ToArray(),
            channels = new[] { "matches", "heartbeat" }
        });
    }

    // In-progress 1m candle builders, keyed by product_id
    private readonly Dictionary<string, CandleBuilder> _builders = new();

    protected override Candle? ParseKlineMessage(string message)
    {
        // Every message (including heartbeat every second) triggers a flush check
        FlushCompleted();

        var doc = JsonDocument.Parse(message);
        var root = doc.RootElement;

        if (!root.TryGetProperty("type", out var typeProp)) return null;
        var msgType = typeProp.GetString();
        if (msgType != "match" && msgType != "last_match") return null;

        var productId = root.GetProperty("product_id").GetString()!;
        var price     = decimal.Parse(root.GetProperty("price").GetString()!);
        var size      = decimal.Parse(root.GetProperty("size").GetString()!);
        var time      = DateTime.Parse(root.GetProperty("time").GetString()!,
                            null, System.Globalization.DateTimeStyles.RoundtripKind);
        var minuteStart = new DateTime(time.Year, time.Month, time.Day,
                                       time.Hour, time.Minute, 0, DateTimeKind.Utc);

        if (!_builders.TryGetValue(productId, out var builder) || builder.OpenTime != minuteStart)
        {
            // New minute — start a fresh builder (old one flushed by FlushCompleted above)
            _builders[productId] = new CandleBuilder
            {
                OpenTime = minuteStart,
                Open     = price,
                High     = price,
                Low      = price,
                Close    = price,
                Volume   = size
            };
        }
        else
        {
            builder.High   = Math.Max(builder.High, price);
            builder.Low    = Math.Min(builder.Low, price);
            builder.Close  = price;
            builder.Volume += size;
        }

        return null; // candles are emitted via FlushCompleted → EmitCandle
    }

    // Emit any builder whose minute has fully elapsed
    private void FlushCompleted()
    {
        var now = DateTime.UtcNow;
        foreach (var key in _builders.Keys.ToList())
        {
            var b = _builders[key];
            if (b.OpenTime.AddMinutes(1) <= now)
            {
                EmitCandle(b.ToCandle(key));
                _builders.Remove(key);
            }
        }
    }

    private class CandleBuilder
    {
        public DateTime OpenTime { get; set; }
        public decimal  Open     { get; set; }
        public decimal  High     { get; set; }
        public decimal  Low      { get; set; }
        public decimal  Close    { get; set; }
        public decimal  Volume   { get; set; }

        public Candle ToCandle(string symbol) => new()
        {
            Symbol   = symbol,
            OpenTime = OpenTime,
            Open     = Open,
            High     = High,
            Low      = Low,
            Close    = Close,
            Volume   = Volume
        };
    }
}
