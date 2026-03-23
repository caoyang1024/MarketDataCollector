using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public class GateIOClient : ExchangeClientBase
{
    public GateIOClient(IHttpClientFactory httpFactory, ILogger<GateIOClient> logger)
        : base(httpFactory, logger) { }

    public override string Name => "GateIO";
    protected override int MaxCandlesPerRequest => 1000;

    public override string FormatSymbol(string symbol) => symbol;

    protected override async Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct)
    {
        using var http = CreateHttp();
        var url = $"/api/v4/spot/candlesticks?currency_pair={formattedSymbol}&interval=1m&from={ToUnixSeconds(from)}&to={ToUnixSeconds(to)}&limit={MaxCandlesPerRequest}";
        var response = await http.GetStringAsync(url, ct);
        var data = JsonSerializer.Deserialize<JsonElement[]>(response, JsonOpts)!;

        // GateIO spot format: [timestamp(s), baseVol, close, high, low, open, quoteVol, isClosed]
        return data.Select(arr =>
        {
            var items = arr.EnumerateArray().ToList();
            return new Candle
            {
                OpenTime = FromUnixSeconds(long.Parse(items[0].GetString()!)),
                Open = decimal.Parse(items[5].GetString()!),
                High = decimal.Parse(items[3].GetString()!),
                Low = decimal.Parse(items[4].GetString()!),
                Close = decimal.Parse(items[2].GetString()!),
                Volume = decimal.Parse(items[1].GetString()!)
            };
        }).ToList();
    }
}
