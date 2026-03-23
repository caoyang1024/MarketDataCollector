using MarketData.Models;

namespace MarketData.WebSockets;

public interface IExchangeWebSocket
{
    string Name { get; }
    event Action<Candle>? OnCandle;
    Task RunAsync(IReadOnlyList<string> symbols, CancellationToken ct);
}
