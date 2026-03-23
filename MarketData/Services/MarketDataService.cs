using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MarketData.Config;
using MarketData.Exchanges;
using MarketData.Storage;

namespace MarketData.Services;

public class MarketDataService : BackgroundService
{
    private readonly ILogger<MarketDataService> _logger;
    private readonly MarketDataConfig _config;
    private readonly QuestDbWriter _db;
    private readonly IEnumerable<IExchangeClient> _exchangeClients;
    private readonly List<ExchangeMapping> _mappings;

    public MarketDataService(
        ILogger<MarketDataService> logger,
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
        _logger.LogInformation("MarketDataService starting — initializing QuestDB table");
        await _db.InitializeAsync(stoppingToken);

        _logger.LogInformation("Loaded {Count} exchange mappings: {Details}",
            _mappings.Count, string.Join(", ", _mappings.Select(m => $"{m.Exchange}({m.Symbols.Count} symbols)")));

        _logger.LogInformation("Starting backfill for {Days}-day rolling window", _config.RollingWindowDays);
        await BackfillAsync(stoppingToken);
        _logger.LogInformation("Backfill complete — switching to continuous polling every {Seconds}s", _config.PollIntervalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            await PollAsync(stoppingToken);
            await Task.Delay(TimeSpan.FromSeconds(_config.PollIntervalSeconds), stoppingToken);
        }
    }

    private async Task BackfillAsync(CancellationToken ct)
    {
        var windowStart = DateTime.UtcNow.AddDays(-_config.RollingWindowDays);
        var now = DateTime.UtcNow.AddMinutes(-1);

        var tasks = new List<Task>();
        foreach (var mapping in _mappings)
        {
            var client = _exchangeClients.FirstOrDefault(c =>
                c.Name.Equals(mapping.Exchange, StringComparison.OrdinalIgnoreCase));
            if (client == null)
            {
                _logger.LogWarning("No client registered for exchange {Exchange}", mapping.Exchange);
                continue;
            }

            foreach (var symbol in mapping.Symbols)
            {
                tasks.Add(BackfillPairAsync(client, symbol, windowStart, now, ct));
            }
        }

        await Task.WhenAll(tasks);
    }

    private async Task BackfillPairAsync(
        IExchangeClient client, string symbol, DateTime from, DateTime to, CancellationToken ct)
    {
        try
        {
            var lastTs = await _db.GetLastTimestampAsync(symbol, client.Name, ct);
            var effectiveFrom = lastTs.HasValue ? lastTs.Value.AddMinutes(1) : from;

            if (effectiveFrom >= to)
            {
                _logger.LogInformation("[{Exchange}/{Symbol}] Already up to date", client.Name, symbol);
                return;
            }

            _logger.LogInformation("[{Exchange}/{Symbol}] Backfilling from {From} to {To}",
                client.Name, symbol, effectiveFrom, to);

            var candles = await client.GetCandlesAsync(symbol, effectiveFrom, to, ct);

            if (candles.Count > 0)
            {
                await _db.InsertCandlesAsync(candles, ct);
                _logger.LogInformation("[{Exchange}/{Symbol}] Backfilled {Count} candles",
                    client.Name, symbol, candles.Count);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Exchange}/{Symbol}] Backfill failed", client.Name, symbol);
        }
    }

    private async Task PollAsync(CancellationToken ct)
    {
        var now = DateTime.UtcNow.AddMinutes(-1);

        var tasks = new List<Task>();
        foreach (var mapping in _mappings)
        {
            var client = _exchangeClients.FirstOrDefault(c =>
                c.Name.Equals(mapping.Exchange, StringComparison.OrdinalIgnoreCase));
            if (client == null) continue;

            foreach (var symbol in mapping.Symbols)
            {
                tasks.Add(PollPairAsync(client, symbol, now, ct));
            }
        }

        await Task.WhenAll(tasks);
    }

    private async Task PollPairAsync(
        IExchangeClient client, string symbol, DateTime now, CancellationToken ct)
    {
        try
        {
            var lastTs = await _db.GetLastTimestampAsync(symbol, client.Name, ct);
            var from = lastTs.HasValue
                ? lastTs.Value.AddMinutes(1)
                : now.AddDays(-_config.RollingWindowDays);

            if (from >= now) return;

            var candles = await client.GetCandlesAsync(symbol, from, now, ct);
            if (candles.Count > 0)
            {
                await _db.InsertCandlesAsync(candles, ct);
                _logger.LogInformation("[{Exchange}/{Symbol}] Polled {Count} new candles",
                    client.Name, symbol, candles.Count);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Exchange}/{Symbol}] Poll failed — will retry next cycle",
                client.Name, symbol);
        }
    }
}
