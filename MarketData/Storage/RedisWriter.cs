using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MarketData.Config;
using MarketData.Models;
using StackExchange.Redis;

namespace MarketData.Storage;

public class RedisWriter
{
    private readonly ILogger<RedisWriter> _logger;
    private readonly IConnectionMultiplexer _redis;
    private readonly int _retentionMinutes;

    public RedisWriter(IConnectionMultiplexer redis, IOptions<RedisConfig> config, ILogger<RedisWriter> logger)
    {
        _redis = redis;
        _logger = logger;
        _retentionMinutes = config.Value.RetentionMinutes;
    }

    private static string Key(string exchange, string symbol) => $"kline:{exchange}:{symbol}:1m";

    public async Task WriteCandleAsync(Candle candle)
    {
        var db = _redis.GetDatabase();
        var key = Key(candle.Exchange, candle.Symbol);
        var score = new DateTimeOffset(candle.OpenTime, TimeSpan.Zero).ToUnixTimeSeconds();

        var json = JsonSerializer.Serialize(new
        {
            t = score,
            o = candle.Open,
            h = candle.High,
            l = candle.Low,
            c = candle.Close,
            v = candle.Volume,
            nv = candle.NormalizedVolume
        });

        // Remove any existing entries for this exact timestamp, then add new one
        await db.SortedSetRemoveRangeByScoreAsync(key, score, score);
        await db.SortedSetAddAsync(key, json, score);

        // Trim entries older than retention window
        var cutoff = DateTimeOffset.UtcNow.AddMinutes(-_retentionMinutes).ToUnixTimeSeconds();
        await db.SortedSetRemoveRangeByScoreAsync(key, double.NegativeInfinity, cutoff);
    }

    public async Task WriteCandlesAsync(IEnumerable<Candle> candles)
    {
        var db = _redis.GetDatabase();
        var grouped = candles.GroupBy(c => Key(c.Exchange, c.Symbol));

        foreach (var group in grouped)
        {
            var entries = group.Select(c =>
            {
                var score = new DateTimeOffset(c.OpenTime, TimeSpan.Zero).ToUnixTimeSeconds();
                var json = JsonSerializer.Serialize(new
                {
                    t = score,
                    o = c.Open,
                    h = c.High,
                    l = c.Low,
                    c = c.Close,
                    v = c.Volume,
                    nv = c.NormalizedVolume
                });
                return new SortedSetEntry(json, score);
            }).ToArray();

            await db.SortedSetAddAsync(group.Key, entries);

            var cutoff = DateTimeOffset.UtcNow.AddMinutes(-_retentionMinutes).ToUnixTimeSeconds();
            await db.SortedSetRemoveRangeByScoreAsync(group.Key, double.NegativeInfinity, cutoff);
        }
    }
}
