# MarketData

A production-grade cryptocurrency market data aggregator for 1-minute OHLCV candles. Collects historical and real-time data from 7 major exchanges, persists to QuestDB (time-series), and caches live data in Redis.

---

## Overview

```
REST Polling (MarketDataService)
  └── IExchangeClient × 7  →  QuestDB  (7-day rolling history)

WebSocket Streams (LiveDataService)
  └── IExchangeWebSocket × 7  →  Redis  (2-hour live cache)

Gap Repair (GapDetectorService)
  └── Detects hours with <58 candles  →  re-fetches  →  QuestDB
```

**Exchanges:** Binance · Bitget · Bybit · Coinbase · Gate.io · MEXC · OKX

**Default symbols tracked:** PAXG (Paxos Gold) and XAUT (Tether Gold) pairs — configurable via `appsettings.json`.

---

## Prerequisites

| Dependency | Version | Purpose |
|---|---|---|
| .NET | 10.0 | Runtime |
| QuestDB | any | Persistent OHLCV storage (HTTP on port 9000) |
| Redis | any | Live candle cache (port 6379) |

Both QuestDB and Redis must be running locally before starting the application.

---

## Quick Start

```bash
# 1. Start dependencies
# (QuestDB on :9000, Redis on :6379)

# 2. Configure exchange/symbol mappings
#    Edit MarketData/appsettings.json

# 3. Run
dotnet run --project MarketData
```

On first run, the `candles` table is automatically created in QuestDB.

---

## Configuration (`appsettings.json`)

```json
{
  "QuestDb": {
    "Host": "localhost",
    "Port": 9000
  },
  "MarketData": {
    "RollingWindowDays": 7,        // Historical backfill depth
    "PollIntervalSeconds": 60,     // REST polling frequency
    "GapDetectionIntervalMinutes": 30
  },
  "Redis": {
    "Host": "localhost",
    "Port": 6379,
    "RetentionMinutes": 120        // TTL for live candle cache
  },
  "ExchangeMappings": [
    { "Exchange": "Binance", "Symbols": ["PAXGUSDT", "PAXGUSDC"] },
    { "Exchange": "Bybit",   "Symbols": ["PAXGUSDT", "XAUTUSDT"] }
    // ...
  ]
}
```

To track different assets, add/remove entries from `ExchangeMappings`. Symbol format follows each exchange's native convention (see [Symbol Formatting](#symbol-formatting) below).

---

## Architecture

### Background Services

Three `BackgroundService` instances run concurrently from startup:

#### `MarketDataService` — Historical REST polling
1. Creates QuestDB table schema on startup.
2. **Backfill:** Fetches all candles from `(now - RollingWindowDays)` to present per exchange/symbol pair. Resumes from the last stored timestamp if data already exists.
3. **Poll loop:** Every `PollIntervalSeconds`, fetches the latest candles for all pairs and inserts new data.

#### `LiveDataService` — Real-time WebSocket streams
1. Connects all 7 exchange WebSocket clients.
2. Routes `OnCandle` events to `RedisWriter` (fire-and-forget).
3. Each exchange handles its own reconnection loop with 5-second backoff.

#### `GapDetectorService` — Gap detection and repair
1. Waits 5 minutes after startup (for backfill to complete).
2. Every `GapDetectionIntervalMinutes`, queries QuestDB for hours with fewer than 58 candles in the rolling window.
3. Re-fetches and inserts missing candles for detected gaps.

---

### Exchange Clients (`IExchangeClient`)

```csharp
public interface IExchangeClient
{
    string Name { get; }
    Task<List<Candle>> GetCandlesAsync(string symbol, DateTime from, DateTime to, CancellationToken ct);
    string FormatSymbol(string symbol);
}
```

`ExchangeClientBase` implements automatic pagination: large date ranges are split into windows of `MaxCandlesPerRequest` (100–2000 depending on exchange). A 250 ms delay is applied between pages to respect rate limits.

| Exchange | Max per request | Notes |
|---|---|---|
| Binance | 1500 | Futures endpoint; PAXGUSDC uses spot endpoint |
| Bitget | 1000 | |
| Bybit | 1000 | Results returned descending; re-sorted ascending |
| Coinbase | 300 | |
| Gate.io | 2000 | Contract size multiplier applied |
| MEXC | 2000 | Transposed response format (arrays per field) |
| OKX | 100 | Uses `before`/`after` cursor pagination |

---

### WebSocket Clients (`IExchangeWebSocket`)

```csharp
public interface IExchangeWebSocket
{
    string Name { get; }
    event Action<Candle>? OnCandle;
    Task RunAsync(IReadOnlyList<string> symbols, CancellationToken ct);
}
```

`ExchangeWebSocketBase` handles:
- Frame reassembly (16 KB buffer)
- Ping/pong keepalive (20 s interval)
- Auto-reconnect on disconnection

**Special cases:**
- **Coinbase:** No native kline stream — aggregates individual trade events into 1-minute candles internally, emitting on minute boundary transitions.
- **Gate.io:** Sends one subscription message per symbol (newline-separated).

---

### Storage

#### QuestDB — `QuestDbWriter`

Table schema:
```sql
CREATE TABLE IF NOT EXISTS candles (
    symbol           SYMBOL,
    exchange         SYMBOL,
    open             DOUBLE,
    high             DOUBLE,
    low              DOUBLE,
    close            DOUBLE,
    volume           DOUBLE,
    normalized_volume DOUBLE,
    timestamp        TIMESTAMP
) TIMESTAMP(timestamp) PARTITION BY DAY;
```

Inserts are batched in groups of 200 via the QuestDB HTTP `/exec` endpoint.

#### Redis — `RedisWriter`

Key pattern: `kline:{exchange}:{symbol}:1m`

Each key is a sorted set where the score is the Unix timestamp (seconds). Members are compact JSON:
```json
{ "t": 1700000000, "o": 1950.5, "h": 1951.2, "l": 1949.8, "c": 1950.9, "v": 12.5, "nv": 12.5 }
```

On every write, entries older than `RetentionMinutes` are automatically trimmed.

---

### Data Model

```csharp
public class Candle
{
    public string Symbol   { get; set; }
    public string Exchange { get; set; }
    public DateTime OpenTime { get; set; }     // UTC, minute granularity
    public decimal Open   { get; set; }
    public decimal High   { get; set; }
    public decimal Low    { get; set; }
    public decimal Close  { get; set; }
    public decimal Volume { get; set; }
    public decimal NormalizedVolume { get; set; } // Volume × ContractMultiplier
}
```

---

## Symbol Formatting

Symbols in `ExchangeMappings` must match the format expected by each exchange client:

| Exchange | Example symbol | Notes |
|---|---|---|
| Binance | `PAXGUSDT` | Pass as-is |
| Bitget | `PAXGUSDT` | Pass as-is |
| Bybit | `PAXGUSDT` | Pass as-is; category (linear/spot) auto-detected |
| Coinbase | `PAXG-USDT` | Hyphen-separated |
| Gate.io | `PAXG_USDT` | Underscore-separated |
| MEXC | `GOLD(PAXG)USDT` | Config display name; mapped to `PAXG_USDT` internally |
| OKX | `PAXG-USDT-SWAP` | Pass as-is |

---

## Volume Normalization

Some exchanges report volume in contract units rather than base asset units. `NormalizedVolume` applies a `ContractMultiplier`:

| Exchange | Multiplier | Reason |
|---|---|---|
| Gate.io | 0.001 | Contract size = 0.001 base asset |
| MEXC | 0.001 | Contract size = 0.001 base asset |
| Others | 1.0 | Already in base asset units |

---

## Project Structure

```
MarketData/
├── Program.cs                   Entry point, DI registration
├── appsettings.json             Runtime configuration
├── Config/
│   └── AppConfig.cs             Configuration POCOs
├── Models/
│   └── Candle.cs                OHLCV data model
├── Exchanges/
│   ├── IExchangeClient.cs       REST client interface
│   ├── ExchangeClientBase.cs    Pagination, rate limiting, normalization
│   ├── BinanceClient.cs
│   ├── BitgetClient.cs
│   ├── BybitClient.cs
│   ├── CoinbaseClient.cs
│   ├── GateIOClient.cs
│   ├── MexcClient.cs
│   └── OkxClient.cs
├── WebSockets/
│   ├── IExchangeWebSocket.cs    WebSocket client interface
│   ├── ExchangeWebSocketBase.cs Reconnect, keepalive, frame assembly
│   ├── BinanceWebSocket.cs
│   ├── BitgetWebSocket.cs
│   ├── BybitWebSocket.cs
│   ├── CoinbaseWebSocket.cs     Trade aggregation → kline
│   ├── GateIOWebSocket.cs
│   ├── MexcWebSocket.cs
│   └── OkxWebSocket.cs
├── Services/
│   ├── MarketDataService.cs     Historical backfill + REST polling
│   ├── LiveDataService.cs       WebSocket stream manager
│   └── GapDetectorService.cs   Gap detection + repair
└── Storage/
    ├── QuestDbWriter.cs         Time-series persistence
    └── RedisWriter.cs           Live data cache
```
