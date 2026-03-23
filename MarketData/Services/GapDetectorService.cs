using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MarketData.Config;
using MarketData.Exchanges;
using MarketData.Storage;

namespace MarketData.Services;

public class GapDetectorService : BackgroundService
{
    private readonly ILogger<GapDetectorService> _logger;
    private readonly MarketDataConfig _config;
    private readonly QuestDbWriter _db;
    private readonly IEnumerable<IExchangeClient> _exchangeClients;
    private readonly List<ExchangeMapping> _mappings;

    public GapDetectorService(
        ILogger<GapDetectorService> logger,
        IOptions<MarketDataConfig> config,
        QuestDbWriter db,
        IEnumerable<IExchangeClient> exchangeClients,
        List<ExchangeMapping> mappings)
    {
        _logger = logger;
        _config = config.Value;
        _db = db;
        _exchangeClients = exchangeClients;
        _mappings = mappings;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Wait for initial backfill to complete
        await Task.Delay(TimeSpan.FromMinutes(5), stoppingToken);

        _logger.LogInformation("GapDetectorService starting — will run every {Minutes} minutes",
            _config.GapDetectionIntervalMinutes);

        while (!stoppingToken.IsCancellationRequested)
        {
            await DetectAndRepairGapsAsync(stoppingToken);
            await Task.Delay(TimeSpan.FromMinutes(_config.GapDetectionIntervalMinutes), stoppingToken);
        }
    }

    private async Task DetectAndRepairGapsAsync(CancellationToken ct)
    {
        var windowStart = DateTime.UtcNow.AddDays(-_config.RollingWindowDays);
        var now = DateTime.UtcNow.AddMinutes(-1);

        foreach (var mapping in _mappings)
        {
            var client = _exchangeClients.FirstOrDefault(c =>
                c.Name.Equals(mapping.Exchange, StringComparison.OrdinalIgnoreCase));
            if (client == null) continue;

            foreach (var symbol in mapping.Symbols)
            {
                try
                {
                    await RepairGapsForPairAsync(client, symbol, windowStart, now, ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "[GapDetector][{Exchange}/{Symbol}] Gap repair failed",
                        client.Name, symbol);
                }
            }
        }
    }

    private async Task RepairGapsForPairAsync(
        IExchangeClient client, string symbol, DateTime from, DateTime to, CancellationToken ct)
    {
        var hourlyCounts = await _db.GetHourlyCandleCountsAsync(symbol, client.Name, from, to, ct);

        var gapHours = hourlyCounts.Where(h => h.Count < 58).ToList();

        if (gapHours.Count == 0) return;

        _logger.LogInformation("[GapDetector][{Exchange}/{Symbol}] Found {Count} hours with gaps, repairing...",
            client.Name, symbol, gapHours.Count);

        foreach (var (hour, count) in gapHours)
        {
            try
            {
                var hourEnd = hour.AddHours(1);
                var candles = await client.GetCandlesAsync(symbol, hour, hourEnd, ct);

                if (candles.Count > 0)
                {
                    await _db.InsertCandlesAsync(candles, ct);
                    _logger.LogDebug("[GapDetector][{Exchange}/{Symbol}] Repaired hour {Hour}: {Before} -> {After} candles",
                        client.Name, symbol, hour, count, candles.Count);
                }

                await Task.Delay(300, ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "[GapDetector][{Exchange}/{Symbol}] Failed to repair hour {Hour}",
                    client.Name, symbol, hour);
            }
        }
    }
}
