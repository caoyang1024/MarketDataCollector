using System.Text.Json;
using Microsoft.Extensions.Logging;
using MarketData.Models;

namespace MarketData.Exchanges;

public abstract class ExchangeClientBase : IExchangeClient
{
    private readonly IHttpClientFactory _httpFactory;
    protected readonly ILogger Logger;
    protected static readonly JsonSerializerOptions JsonOpts = new() { PropertyNameCaseInsensitive = true };

    protected ExchangeClientBase(IHttpClientFactory httpFactory, ILogger logger)
    {
        _httpFactory = httpFactory;
        Logger = logger;
    }

    protected HttpClient CreateHttp() => _httpFactory.CreateClient(Name);

    public abstract string Name { get; }
    public abstract string FormatSymbol(string symbol);
    protected abstract int MaxCandlesPerRequest { get; }
    protected virtual decimal ContractMultiplier => 1m; // override for contract-based exchanges

    public async Task<List<Candle>> GetCandlesAsync(string symbol, DateTime from, DateTime to, CancellationToken ct = default)
    {
        var allCandles = new List<Candle>();
        var currentFrom = from;
        var formattedSymbol = FormatSymbol(symbol);

        while (currentFrom < to)
        {
            var currentTo = currentFrom.AddMinutes(MaxCandlesPerRequest);
            if (currentTo > to) currentTo = to;

            try
            {
                var candles = await FetchPageAsync(formattedSymbol, currentFrom, currentTo, ct);

                // Filter out candles outside requested range (prevents infinite loops)
                candles = candles.Where(c => c.OpenTime >= currentFrom && c.OpenTime < to.AddMinutes(1)).ToList();

                foreach (var c in candles)
                {
                    c.Symbol = formattedSymbol;
                    c.Exchange = Name;
                    c.NormalizedVolume = c.Volume * ContractMultiplier;
                }

                allCandles.AddRange(candles);

                if (candles.Count == 0)
                {
                    Logger.LogWarning("[{Exchange}] No candles returned for {Symbol} from {From} to {To}",
                        Name, symbol, currentFrom, currentTo);
                    currentFrom = currentTo;
                }
                else
                {
                    currentFrom = candles.Max(c => c.OpenTime).AddMinutes(1);
                }
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "[{Exchange}] Error fetching {Symbol} from {From} to {To}",
                    Name, symbol, currentFrom, currentTo);
                currentFrom = currentTo;
            }

            // Rate limit between pages
            await Task.Delay(250, ct);
        }

        return allCandles;
    }

    protected abstract Task<List<Candle>> FetchPageAsync(
        string formattedSymbol, DateTime from, DateTime to, CancellationToken ct);

    protected static long ToUnixMs(DateTime dt) =>
        new DateTimeOffset(dt, TimeSpan.Zero).ToUnixTimeMilliseconds();

    protected static long ToUnixSeconds(DateTime dt) =>
        new DateTimeOffset(dt, TimeSpan.Zero).ToUnixTimeSeconds();

    protected static DateTime FromUnixMs(long ms) =>
        DateTimeOffset.FromUnixTimeMilliseconds(ms).UtcDateTime;

    protected static DateTime FromUnixSeconds(long seconds) =>
        DateTimeOffset.FromUnixTimeSeconds(seconds).UtcDateTime;
}
