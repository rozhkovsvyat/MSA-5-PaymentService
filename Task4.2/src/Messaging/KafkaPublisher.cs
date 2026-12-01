using System.Text.Json;
using Confluent.Kafka;

namespace Messaging;

public interface IMessagePublisher
{
    /// <summary>Отправляет сообщение и ждёт подтверждения брокера.</summary>
    /// <exception cref="MessageNotPublishedException">Брокер не подтвердил запись: сообщение могло не уйти.</exception>
    Task PublishAsync<T>(string topic, string key, T message, CancellationToken ct);
}

public sealed class MessageNotPublishedException(string topic, string reason)
    : Exception($"сообщение в {topic} не отправлено: {reason}");

/// <summary>
/// Издатель Kafka: запись подтверждают все реплики. Идемпотентный издатель не даёт дубликатов, когда сам повторяет
/// запись внутри одной отправки. Если же отправка не дождалась подтверждения и шаг отправил сообщение снова,
/// в топике может оказаться две копии: их отсекают получатели — банк по ключу операции, Notification Service
/// по ключу уведомления, Zeebe по идентификатору сообщения.
/// </summary>
public sealed class KafkaPublisher(string bootstrapServers) : IMessagePublisher, IDisposable
{
    private readonly IProducer<string, string> producer = new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = bootstrapServers,
        Acks = Acks.All,
        EnableIdempotence = true,
        LingerMs = 0,
        MessageTimeoutMs = 5000,
        SocketNagleDisable = true,
    }).Build();

    public async Task PublishAsync<T>(string topic, string key, T message, CancellationToken ct)
    {
        try
        {
            await producer.ProduceAsync(topic,
                new Message<string, string> { Key = key, Value = JsonSerializer.Serialize(message, MessageJson.Options) }, ct);
        }
        catch (ProduceException<string, string> e)
        {
            throw new MessageNotPublishedException(topic, e.Error.Reason);
        }
    }

    public void Dispose() => producer.Dispose();
}
