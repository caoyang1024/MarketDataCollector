using System.Net;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MarketData.Config;
using MarketData.Models;

namespace MarketData.Storage;

public class QuestDbWriter
{
    private readonly ILogger<QuestDbWriter> _logger;
    private readonly HttpClient _http;

    public QuestDbWriter(IOptions<QuestDbConfig> config, ILogger<QuestDbWriter> logger, IHttpClientFactory httpFactory)
    {
        _logger = logger;
        _http = httpFactory.CreateClient("QuestDb");
        _http.BaseAddress = new Uri($"http://{config.Value.Host}:{config.Value.Port}");
    }

    private async Task<JsonElement?> ExecAsync(string sql, CancellationToken ct = default)
    {
        var url = $"/exec?query={Uri.EscapeDataString(sql)}";
        var response = await _http.GetAsync(url, ct);
        var body = await response.Content.ReadAsStringAsync(ct);

        if (!response.IsSuccessStatusCode)
        {
            _logger.LogError("QuestDB query failed ({Status}): {Body}\nSQL: {Sql}",
                response.StatusCode, body, sql);
            return null;
        }

        return JsonSerializer.Deserialize<JsonElement>(body);
    }

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        // WAL + DEDUP: duplicate (timestamp, symbol, exchange) rows are upserted, not doubled
        var sql = @"CREATE TABLE IF NOT EXISTS candles (
            symbol SYMBOL,
            exchange SYMBOL,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume DOUBLE,
            normalized_volume DOUBLE,
            timestamp TIMESTAMP
        ) TIMESTAMP(timestamp) PARTITION BY DAY WAL
        DEDUP UPSERT KEYS(timestamp, symbol, exchange);";

        await ExecAsync(sql, ct);
        _logger.LogInformation("QuestDB candles table initialized (WAL + DEDUP)");
    }

    public async Task InsertCandlesAsync(List<Candle> candles, CancellationToken ct = default)
    {
        if (candles.Count == 0) return;

        const int batchSize = 200;
        for (int i = 0; i < candles.Count; i += batchSize)
        {
            var batch = candles.Skip(i).Take(batchSize).ToList();
            var rows = batch.Select(c =>
            {
                var ts = new DateTimeOffset(c.OpenTime, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000L; // QuestDB expects microseconds
                return $"('{Escape(c.Symbol)}', '{Escape(c.Exchange)}', {(double)c.Open}, {(double)c.High}, {(double)c.Low}, {(double)c.Close}, {(double)c.Volume}, {(double)c.NormalizedVolume}, {ts})";
            });

            var sql = $"INSERT INTO candles (symbol, exchange, open, high, low, close, volume, normalized_volume, timestamp) VALUES {string.Join(", ", rows)};";
            await ExecAsync(sql, ct);
        }

        _logger.LogDebug("Inserted {Count} candles for {Symbol}/{Exchange}",
            candles.Count, candles[0].Symbol, candles[0].Exchange);
    }

    public Task WriteCandleAsync(Candle candle, CancellationToken ct = default)
        => InsertCandlesAsync([candle], ct);

    public async Task<DateTime?> GetLastTimestampAsync(string symbol, string exchange, CancellationToken ct = default)
    {
        var sql = $"SELECT max(timestamp) FROM candles WHERE symbol = '{Escape(symbol)}' AND exchange = '{Escape(exchange)}';";
        var result = await ExecAsync(sql, ct);

        if (result == null) return null;

        var dataset = result.Value.GetProperty("dataset");
        if (dataset.GetArrayLength() == 0) return null;

        var row = dataset[0];
        var val = row[0];
        if (val.ValueKind == JsonValueKind.Null || val.ValueKind == JsonValueKind.Undefined)
            return null;

        // QuestDB returns timestamps as ISO 8601 strings
        var tsStr = val.GetString();
        if (string.IsNullOrEmpty(tsStr)) return null;

        return DateTime.Parse(tsStr, null, System.Globalization.DateTimeStyles.AdjustToUniversal);
    }

    public async Task<List<(DateTime Hour, int Count)>> GetHourlyCandleCountsAsync(
        string symbol, string exchange, DateTime from, DateTime to, CancellationToken ct = default)
    {
        var fromStr = from.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ");
        var toStr = to.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ");

        var sql = $@"SELECT timestamp, count() as cnt
            FROM candles
            WHERE symbol = '{Escape(symbol)}' AND exchange = '{Escape(exchange)}'
              AND timestamp >= '{fromStr}' AND timestamp < '{toStr}'
            SAMPLE BY 1h
            ALIGN TO CALENDAR;";

        var result = await ExecAsync(sql, ct);
        var results = new List<(DateTime, int)>();

        if (result == null) return results;

        var dataset = result.Value.GetProperty("dataset");
        foreach (var row in dataset.EnumerateArray())
        {
            var ts = DateTime.Parse(row[0].GetString()!, null, System.Globalization.DateTimeStyles.AdjustToUniversal);
            var count = row[1].GetInt32();
            results.Add((ts, count));
        }

        return results;
    }

    private static string Escape(string value) => value.Replace("'", "''");
}
