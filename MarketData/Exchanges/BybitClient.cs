using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public class BybitClient : ExchangeClientBase
{
    public BybitClient(IHttpClientFactory httpFactory, ILogger<BybitClient> logger)
        : base(httpFactory, logger) { }

    public override string Name => "Bybit";
    protected override int MaxCandlesPerRequest => 1000;

    public override string FormatSymbol(string symbol) => symbol;

    protected override async Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct)
    {
        using var http = CreateHttp();
        var url = $"/v5/market/kline?category=spot&symbol={formattedSymbol}&interval=1&start={ToUnixMs(from)}&end={ToUnixMs(to)}&limit={MaxCandlesPerRequest}";
        var response = await http.GetStringAsync(url, ct);
        var doc = JsonSerializer.Deserialize<JsonElement>(response, JsonOpts);
        var list = doc.GetProperty("result").GetProperty("list");

        var candles = new List<Candle>();
        foreach (var arr in list.EnumerateArray())
        {
            var items = arr.EnumerateArray().ToList();
            candles.Add(new Candle
            {
                OpenTime = FromUnixMs(long.Parse(items[0].GetString()!)),
                Open = decimal.Parse(items[1].GetString()!),
                High = decimal.Parse(items[2].GetString()!),
                Low = decimal.Parse(items[3].GetString()!),
                Close = decimal.Parse(items[4].GetString()!),
                Volume = decimal.Parse(items[5].GetString()!)
            });
        }

        // Bybit returns in descending order
        candles.Sort((a, b) => a.OpenTime.CompareTo(b.OpenTime));
        return candles;
    }
}
