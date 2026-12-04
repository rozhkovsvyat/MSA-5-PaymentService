using BankIntegrationService;
using Messaging;

// Bank Integration Service: шлюз к банку. Берёт команды и запросы статуса из Kafka, вызывает REST API банка
// и публикует результат. О процессе платежа не знает.
var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss.fff "; o.IncludeScopes = false; });
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);
builder.Logging.AddFilter("System.Net.Http", LogLevel.Warning);

foreach (var required in new[] { "KAFKA_BOOTSTRAP", "BANK_URL" })
{
    if (!string.IsNullOrWhiteSpace(config[required])) continue;
    Console.Error.WriteLine($"bank-integration-service не запущен: не задан {required}");
    return 1;
}
var kafka = config["KAFKA_BOOTSTRAP"]!;
var bankUrl = new Uri(config["BANK_URL"]!.TrimEnd('/') + "/");

builder.Services.AddSingleton(_ => new HttpClient { BaseAddress = bankUrl, Timeout = config.GetValue("Bank:Timeout", TimeSpan.FromSeconds(5)) });
builder.Services.AddSingleton<IMessagePublisher>(_ => new KafkaPublisher(kafka));
builder.Services.AddSingleton<BankGateway>();
builder.Services.AddSingleton(sp => new KafkaListener(kafka, "bank-integration", Topics.BankCommand,
    sp.GetRequiredService<BankGateway>().HandleAsync, sp.GetRequiredService<ILogger<KafkaListener>>()));
builder.Services.AddHostedService(sp => sp.GetRequiredService<KafkaListener>());

var app = builder.Build();
// готов, когда слушатель подключился к Kafka и дочитал очередь
app.MapGet("/health", (KafkaListener listener) =>
    listener.CaughtUp.IsCompleted ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
app.Run();
return 0;
