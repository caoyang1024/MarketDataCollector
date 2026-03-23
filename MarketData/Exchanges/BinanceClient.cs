using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public class BinanceClient : ExchangeClientBase
{
    public BinanceClient(IHttpClientFactory httpFactory, ILogger<BinanceClient> logger)
        : base(httpFactory, logger) { }

    public override string Name => "Binance";
    protected override int MaxCandlesPerRequest => 1000;

    public override string FormatSymbol(string symbol) => symbol;

    protected override async Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct)
    {
        using var http = CreateHttp();
        var url = $"/api/v3/klines?symbol={formattedSymbol}&interval=1m&startTime={ToUnixMs(from)}&endTime={ToUnixMs(to)}&limit={MaxCandlesPerRequest}";
        var response = await http.GetStringAsync(url, ct);
        var data = JsonSerializer.Deserialize<JsonElement[]>(response, JsonOpts)!;

        return data.Select(arr => new Candle
        {
            OpenTime = FromUnixMs(arr[0].GetInt64()),
            Open = decimal.Parse(arr[1].GetString()!),
            High = decimal.Parse(arr[2].GetString()!),
            Low = decimal.Parse(arr[3].GetString()!),
            Close = decimal.Parse(arr[4].GetString()!),
            Volume = decimal.Parse(arr[5].GetString()!)
        }).ToList();
    }
}
