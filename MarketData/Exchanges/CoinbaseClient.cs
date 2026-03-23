using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public class CoinbaseClient : ExchangeClientBase
{
    public CoinbaseClient(IHttpClientFactory httpFactory, ILogger<CoinbaseClient> logger)
        : base(httpFactory, logger) { }

    public override string Name => "Coinbase";
    protected override int MaxCandlesPerRequest => 300;

    public override string FormatSymbol(string symbol) => symbol;

    protected override async Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct)
    {
        using var http = CreateHttp();
        var url = $"/products/{formattedSymbol}/candles?granularity=60&start={ToUnixSeconds(from)}&end={ToUnixSeconds(to)}";
        var response = await http.GetStringAsync(url, ct);
        var data = JsonSerializer.Deserialize<JsonElement[]>(response, JsonOpts)!;

        // Coinbase format: [time, low, high, open, close, volume]
        var candles = data.Select(arr =>
        {
            var items = arr.EnumerateArray().ToList();
            return new Candle
            {
                OpenTime = FromUnixSeconds(items[0].GetInt64()),
                Low = items[1].GetDecimal(),
                High = items[2].GetDecimal(),
                Open = items[3].GetDecimal(),
                Close = items[4].GetDecimal(),
                Volume = items[5].GetDecimal()
            };
        }).ToList();

        candles.Sort((a, b) => a.OpenTime.CompareTo(b.OpenTime));
        return candles;
    }
}
