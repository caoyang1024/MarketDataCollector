using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MarketData.Config;
using MarketData.Storage;
using MarketData.WebSockets;

namespace MarketData.Services;

public class LiveDataService : BackgroundService
{
    private readonly ILogger<LiveDataService> _logger;
    private readonly RedisWriter _redis;
    private readonly QuestDbWriter _db;
    private readonly CandleStore _store;
    private readonly IEnumerable<IExchangeWebSocket> _wsSockets;
    private readonly List<ExchangeMapping> _mappings;

    public LiveDataService(
        ILogger<LiveDataService> logger,
        RedisWriter redis,
        QuestDbWriter db,
        CandleStore store,
        IEnumerable<IExchangeWebSocket> wsSockets,
        List<ExchangeMapping> mappings)
    {
        _logger = logger;
        _redis = redis;
        _db = db;
        _store = store;
        _wsSockets = wsSockets;
        _mappings = mappings;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("LiveDataService starting — connecting WebSockets to Redis");

        var tasks = new List<Task>();

        foreach (var ws in _wsSockets)
        {
            var mapping = _mappings.FirstOrDefault(m =>
                m.Exchange.Equals(ws.Name, StringComparison.OrdinalIgnoreCase));
            if (mapping == null || mapping.Symbols.Count == 0)
            {
                _logger.LogWarning("[LiveData] No symbols configured for {Exchange}, skipping", ws.Name);
                continue;
            }

            // Wire up candle events → in-memory store + Redis + QuestDB
            ws.OnCandle += candle =>
            {
                _store.Add(candle);

                _ = Task.Run(async () =>
                {
                    try
                    {
                        await Task.WhenAll(
                            _redis.WriteCandleAsync(candle),
                            _db.WriteCandleAsync(candle)
                        );
                        _logger.LogDebug("[LiveData][{Exchange}/{Symbol}] Candle written: {Time}",
                            candle.Exchange, candle.Symbol, candle.OpenTime);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "[LiveData][{Exchange}/{Symbol}] Failed to write candle",
                            candle.Exchange, candle.Symbol);
                    }
                });
            };

            _logger.LogInformation("[LiveData] Starting WebSocket for {Exchange} with {Count} symbols: {Symbols}",
                ws.Name, mapping.Symbols.Count, string.Join(", ", mapping.Symbols));

            tasks.Add(ws.RunAsync(mapping.Symbols, stoppingToken));
        }

        if (tasks.Count == 0)
        {
            _logger.LogWarning("[LiveData] No WebSocket connections to start");
            return;
        }

        _logger.LogInformation("[LiveData] {Count} WebSocket connections started", tasks.Count);
        await Task.WhenAll(tasks);
    }
}
