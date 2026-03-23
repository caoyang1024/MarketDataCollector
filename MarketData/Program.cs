using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MarketData.Config;
using MarketData.Exchanges;
using MarketData.Services;
using MarketData.Storage;
using MarketData.WebSockets;
using StackExchange.Redis;

var builder = Host.CreateApplicationBuilder(args);

// Ensure appsettings.json is loaded from the app's own directory
var appDir = AppContext.BaseDirectory;
builder.Configuration.AddJsonFile(Path.Combine(appDir, "appsettings.json"), optional: false, reloadOnChange: false);

// Configuration
builder.Services.Configure<QuestDbConfig>(builder.Configuration.GetSection("QuestDb"));
builder.Services.Configure<MarketDataConfig>(builder.Configuration.GetSection("MarketData"));
builder.Services.Configure<RedisConfig>(builder.Configuration.GetSection("Redis"));

// Bind exchange mappings from JSON array
var mappings = new List<ExchangeMapping>();
var mappingsSection = builder.Configuration.GetSection("ExchangeMappings");
foreach (var child in mappingsSection.GetChildren())
{
    var mapping = new ExchangeMapping
    {
        Exchange = child["Exchange"] ?? "",
        Symbols = child.GetSection("Symbols").GetChildren().Select(e => e.Value!).ToList()
    };
    mappings.Add(mapping);
}
builder.Services.AddSingleton(mappings);

// Named HttpClients for exchanges
void SetDefaults(HttpClient c, string baseUrl)
{
    c.BaseAddress = new Uri(baseUrl);
    c.DefaultRequestHeaders.UserAgent.ParseAdd("MarketData/1.0");
}
builder.Services.AddHttpClient("Binance", c => SetDefaults(c, "https://api.binance.com"));
builder.Services.AddHttpClient("Bitget", c => SetDefaults(c, "https://api.bitget.com"));
builder.Services.AddHttpClient("Bybit", c => SetDefaults(c, "https://api.bybit.com"));
builder.Services.AddHttpClient("GateIO", c => SetDefaults(c, "https://api.gateio.ws"));
builder.Services.AddHttpClient("MEXC", c => SetDefaults(c, "https://api.mexc.com"));
builder.Services.AddHttpClient("OKX", c => SetDefaults(c, "https://www.okx.com"));
builder.Services.AddHttpClient("Coinbase", c => SetDefaults(c, "https://api.exchange.coinbase.com"));
builder.Services.AddHttpClient("QuestDb");

// Exchange clients as singletons (they use IHttpClientFactory internally)
builder.Services.AddSingleton<IExchangeClient, BinanceClient>();
builder.Services.AddSingleton<IExchangeClient, BitgetClient>();
builder.Services.AddSingleton<IExchangeClient, BybitClient>();
builder.Services.AddSingleton<IExchangeClient, GateIOClient>();
builder.Services.AddSingleton<IExchangeClient, MexcClient>();
builder.Services.AddSingleton<IExchangeClient, OkxClient>();
builder.Services.AddSingleton<IExchangeClient, CoinbaseClient>();

// QuestDB writer
builder.Services.AddSingleton<QuestDbWriter>();

// In-memory candle store (rolling window)
var memWindowHours = builder.Configuration.GetValue<int>("MarketData:MemoryWindowHours", 4);
builder.Services.AddSingleton(new CandleStore(memWindowHours));

// Redis
var redisSection = builder.Configuration.GetSection("Redis");
var redisHost = redisSection["Host"] ?? "localhost";
var redisPort = int.Parse(redisSection["Port"] ?? "6379");
builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect($"{redisHost}:{redisPort}"));
builder.Services.AddSingleton<RedisWriter>();

// WebSocket clients for live streaming
builder.Services.AddSingleton<IExchangeWebSocket, BinanceWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, BitgetWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, BybitWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, GateIOWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, MexcWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, OkxWebSocket>();
builder.Services.AddSingleton<IExchangeWebSocket, CoinbaseWebSocket>();

// Background services
builder.Services.AddHostedService<MarketDataService>();
builder.Services.AddHostedService<GapDetectorService>();
builder.Services.AddHostedService<LiveDataService>();

var host = builder.Build();
await host.RunAsync();
