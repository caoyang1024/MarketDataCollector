using System.Collections.Concurrent;
using MarketData.Models;

namespace MarketData.Storage;

/// <summary>
/// Thread-safe in-memory rolling window of 1-minute candles.
/// Keyed by "Exchange:Symbol". Prunes entries older than WindowHours automatically.
/// </summary>
public class CandleStore
{
    private readonly int _windowHours;
    private readonly ConcurrentDictionary<string, WindowSlot> _slots = new();

    public CandleStore(int windowHours)
    {
        _windowHours = windowHours;
    }

    public int WindowHours => _windowHours;

    /// <summary>Add or update a candle (upsert by OpenTime).</summary>
    public void Add(Candle candle)
    {
        var slot = _slots.GetOrAdd(Key(candle.Exchange, candle.Symbol), _ => new WindowSlot());
        slot.Add(candle, _windowHours);
    }

    /// <summary>Return a snapshot of all candles for a given exchange+symbol, sorted by time.</summary>
    public IReadOnlyList<Candle> Get(string exchange, string symbol)
        => _slots.TryGetValue(Key(exchange, symbol), out var slot) ? slot.Snapshot() : [];

    /// <summary>Return the latest candle for a given exchange+symbol, or null if empty.</summary>
    public Candle? GetLatest(string exchange, string symbol)
        => _slots.TryGetValue(Key(exchange, symbol), out var slot) ? slot.Latest() : null;

    /// <summary>All known exchange:symbol keys currently in the store.</summary>
    public IReadOnlyList<string> Keys => [.. _slots.Keys];

    private static string Key(string exchange, string symbol) => $"{exchange}:{symbol}";

    // ── per-key slot ───────────────────────────────────────────────────────────
    private sealed class WindowSlot
    {
        // SortedList gives O(log n) upsert and cheap front-prune
        private readonly SortedList<DateTime, Candle> _candles = new();
        private readonly object _lock = new();

        public void Add(Candle candle, int windowHours)
        {
            var cutoff = DateTime.UtcNow.AddHours(-windowHours);
            lock (_lock)
            {
                _candles[candle.OpenTime] = candle;          // upsert
                while (_candles.Count > 0 && _candles.Keys[0] < cutoff)
                    _candles.RemoveAt(0);                    // prune front
            }
        }

        public IReadOnlyList<Candle> Snapshot()
        {
            lock (_lock) return [.. _candles.Values];
        }

        public Candle? Latest()
        {
            lock (_lock) return _candles.Count > 0 ? _candles.Values[^1] : null;
        }
    }
}
