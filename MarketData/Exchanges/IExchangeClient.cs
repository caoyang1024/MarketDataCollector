using MarketData.Models;

namespace MarketData.Exchanges;

public interface IExchangeClient
{
    string Name { get; }

    /// <summary>
    /// Fetches 1-minute candles for the given symbol between from and to.
    /// Handles pagination internally to return all candles in the range.
    /// </summary>
    Task<List<Candle>> GetCandlesAsync(string symbol, DateTime from, DateTime to, CancellationToken ct = default);

    /// <summary>
    /// Converts a normalized symbol (e.g. PAXGUSDT) to the exchange-specific format.
    /// </summary>
    string FormatSymbol(string symbol);
}
