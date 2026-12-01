using System.Collections.Concurrent;
using Messaging;

// Notification Service: уведомления клиенту и службе безопасности. Команды приходят из Kafka; в прототипе уведомление
// пишется в лог, повтор с тем же ключом второй раз не отправляется.
var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss.fff "; o.IncludeScopes = false; });
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);

if (string.IsNullOrWhiteSpace(config["KAFKA_BOOTSTRAP"]))
{
    Console.Error.WriteLine("notification-service не запущен: не задан KAFKA_BOOTSTRAP");
    return 1;
}
var kafka = config["KAFKA_BOOTSTRAP"]!;

builder.Services.AddSingleton<IMessagePublisher>(_ => new KafkaPublisher(kafka));
builder.Services.AddSingleton<DeliveryChannel>();
builder.Services.AddSingleton(sp => new KafkaListener(kafka, "notification", Topics.NotificationCommand,
    sp.GetRequiredService<DeliveryChannel>().HandleAsync, sp.GetRequiredService<ILogger<KafkaListener>>()));
builder.Services.AddHostedService(sp => sp.GetRequiredService<KafkaListener>());

var app = builder.Build();
// готов, когда слушатель подключился к Kafka и дочитал очередь
app.MapGet("/health", (KafkaListener listener) =>
    listener.CaughtUp.IsCompleted ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
app.Run();
return 0;

/// <summary>Заглушка канала доставки: первые EmulateFailures попыток по ключу отказывают, Kafka доставит команду снова.</summary>
internal sealed class DeliveryChannel(ILogger<DeliveryChannel> log)
{
    private readonly ConcurrentDictionary<string, bool> sent = new();
    private readonly ConcurrentDictionary<string, int> attempts = new();

    /// <exception cref="UnreadableMessageException">Команда не по контракту.</exception>
    public Task HandleAsync(string topic, string key, string value, CancellationToken ct)
    {
        var notification = MessageJson.Read<NotificationCommand>(value);
        if (sent.ContainsKey(notification.Key))
        {
            log.LogInformation("{PaymentId} уведомление {Key} уже отправлено, повтор второй раз не отправляется",
                notification.PaymentId, notification.Key);
            return Task.CompletedTask;
        }
        if (attempts.AddOrUpdate(notification.Key, 1, (_, n) => n + 1) <= notification.EmulateFailures)
        {
            log.LogWarning("{PaymentId} уведомление {Key} не доставлено: канал доставки недоступен (заглушка)",
                notification.PaymentId, notification.Key);
            throw new InvalidOperationException("канал доставки недоступен");
        }
        sent.TryAdd(notification.Key, true);
        log.LogInformation("{PaymentId} {Recipient}: {Text}", notification.PaymentId, notification.Recipient, notification.Text);
        return Task.CompletedTask;
    }
}
