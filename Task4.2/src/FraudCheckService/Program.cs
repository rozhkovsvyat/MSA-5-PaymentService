using FraudCheckService.Checks;
using Messaging;
using StackExchange.Redis;

// FraudCheck Service: антифрод и внешние проверки (AML, лимиты, GeoRisk). Команды приходят из Kafka, результаты уходят
// туда же. Провайдеры проверок в прототипе — заглушки, их ответы задаёт поле emulate команды. Кеш последних
// результатов AML — Redis.
var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss.fff "; o.IncludeScopes = false; });
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);

foreach (var required in new[] { "KAFKA_BOOTSTRAP", "REDIS" })
{
    if (!string.IsNullOrWhiteSpace(config[required])) continue;
    Console.Error.WriteLine($"fraud-check-service не запущен: не задан {required}");
    return 1;
}
var kafka = config["KAFKA_BOOTSTRAP"]!;
var redis = ConfigurationOptions.Parse(config["REDIS"]!);
var redisTimeout = (int)config.GetValue("Redis:Timeout", TimeSpan.FromMilliseconds(300)).TotalMilliseconds;
redis.AbortOnConnectFail = false;
redis.ConnectTimeout = redis.SyncTimeout = redis.AsyncTimeout = redisTimeout;
redis.BacklogPolicy = BacklogPolicy.FailFast; // недоступный Redis не должен съедать срок проверки
// ответ уходит чуть раньше срока команды, чтобы успеть дойти через Kafka
var responseMargin = config.GetValue("Checks:ResponseMargin", TimeSpan.FromMilliseconds(300));

builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redis));
builder.Services.AddSingleton(sp => new AmlScreeningCache(sp.GetRequiredService<IConnectionMultiplexer>(),
    config.GetValue("Aml:CacheTtl", TimeSpan.FromHours(24)), sp.GetRequiredService<ILogger<AmlScreeningCache>>()));
builder.Services.AddSingleton<IMessagePublisher>(_ => new KafkaPublisher(kafka));
builder.Services.AddSingleton(sp => new FraudChecks(sp.GetRequiredService<AmlScreeningCache>(),
    sp.GetRequiredService<IMessagePublisher>(), responseMargin, sp.GetRequiredService<ILogger<FraudChecks>>()));
// внешние проверки ждут провайдеров до срока ответа, поэтому команды проверяются параллельно
builder.Services.AddSingleton(sp => new KafkaListener(kafka, "fraud-check", Topics.FraudCheckCommand,
    sp.GetRequiredService<FraudChecks>().HandleAsync, sp.GetRequiredService<ILogger<KafkaListener>>(), maxInFlight: 256));
builder.Services.AddHostedService(sp => sp.GetRequiredService<KafkaListener>());

var app = builder.Build();
// готов, когда слушатель подключился к Kafka и дочитал очередь
app.MapGet("/health", (KafkaListener listener) =>
    listener.CaughtUp.IsCompleted ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
app.Run();
return 0;
