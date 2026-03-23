using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

var ws = new ClientWebSocket();
var uri = new Uri("wss://ws-feed.exchange.coinbase.com");

Console.WriteLine($"Connecting to {uri}...");
await ws.ConnectAsync(uri, CancellationToken.None);
Console.WriteLine("Connected!");

// Subscribe to ticker + matches + heartbeat
var sub = JsonSerializer.Serialize(new
{
    type = "subscribe",
    product_ids = new[] { "PAXG-USD" },
    channels = new[] { "ticker", "matches", "heartbeat" }
});
var subBytes = Encoding.UTF8.GetBytes(sub);
await ws.SendAsync(subBytes, WebSocketMessageType.Text, true, CancellationToken.None);
Console.WriteLine("Subscribed. Listening for 30 seconds...\n");

var buffer = new byte[65536];
var deadline = DateTime.UtcNow.AddSeconds(30);
var typeCounts = new Dictionary<string, int>();

while (DateTime.UtcNow < deadline && ws.State == WebSocketState.Open)
{
    using var ms = new MemoryStream();
    WebSocketReceiveResult result;
    do
    {
        result = await ws.ReceiveAsync(buffer, CancellationToken.None);
        ms.Write(buffer, 0, result.Count);
    } while (!result.EndOfMessage);

    var text = Encoding.UTF8.GetString(ms.ToArray());
    var doc = JsonDocument.Parse(text);
    var root = doc.RootElement;

    var type = root.TryGetProperty("type", out var t) ? t.GetString() ?? "?" : "?";
    typeCounts[type] = typeCounts.GetValueOrDefault(type) + 1;

    // Print first occurrence of each type in full
    if (typeCounts[type] == 1)
    {
        Console.WriteLine($"=== First [{type}] ===");
        Console.WriteLine(JsonSerializer.Serialize(root, new JsonSerializerOptions { WriteIndented = true }));
        Console.WriteLine();
    }
    else if (type == "match")
    {
        Console.WriteLine($"[match] price={root.GetProperty("price").GetString()} size={root.GetProperty("size").GetString()} time={root.GetProperty("time").GetString()}");
    }
}

Console.WriteLine("\n=== Summary (30s) ===");
foreach (var kv in typeCounts.OrderByDescending(x => x.Value))
    Console.WriteLine($"  {kv.Key}: {kv.Value} messages");
