namespace MarketData.Config;

public class QuestDbConfig
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 9000;
}

public class MarketDataConfig
{
    public int RollingWindowDays { get; set; } = 7;
    public int PollIntervalSeconds { get; set; } = 60;
    public int GapDetectionIntervalMinutes { get; set; } = 30;
    public int MemoryWindowHours { get; set; } = 4;
}

public class RedisConfig
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 6379;
    public int RetentionMinutes { get; set; } = 120;
}

public class ExchangeMapping
{
    public string Exchange { get; set; } = string.Empty;
    public List<string> Symbols { get; set; } = [];
}
