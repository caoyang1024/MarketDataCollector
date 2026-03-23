using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public class BitgetClient : ExchangeClientBase
{
    public BitgetClient(IHttpClientFactory httpFactory, ILogger<BitgetClient> logger)
        : base(httpFactory, logger) { }

    public override string Name => "Bitget";
    protected override int MaxCandlesPerRequest => 200;

    public override string FormatSymbol(string symbol) => symbol;

    protected override async Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct)
    {
        using var http = CreateHttp();
        var url = $"/api/v2/spot/market/candles?symbol={formattedSymbol}&granularity=1min&startTime={ToUnixMs(from)}&endTime={ToUnixMs(to)}&limit={MaxCandlesPerRequest}";
        var response = await http.GetStringAsync(url, ct);
        var doc = JsonSerializer.Deserialize<JsonElement>(response, JsonOpts);
        var data = doc.GetProperty("data");

        var candles = new List<Candle>();
        foreach (var arr in data.EnumerateArray())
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

        return candles;
    }
}
