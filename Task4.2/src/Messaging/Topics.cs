namespace Messaging;

/// <summary>
/// Топики Kafka. Имена — по конвенции <c>&lt;домен&gt;__v&lt;версия&gt;__&lt;тип&gt;</c>: домен владельца, мажорная версия
/// контракта, тип <c>command</c> или <c>operation-result</c>. Топики объявлены файлами в <c>kafka-topics/</c> и созданы
/// до старта сервисов, сами сервисы их не создают. Ключ каждого сообщения — paymentId: сообщения одного платежа идут
/// по порядку.
/// </summary>
public static class Topics
{
    public const string FraudCheckCommand = "fraud-check__v1__command";
    public const string FraudCheckResult = "fraud-check__v1__operation-result";
    public const string NotificationCommand = "notification__v1__command";
    /// <summary>Операции в банке и запросы их статуса: запрос встаёт в очередь после команды, о которой спрашивает.</summary>
    public const string BankCommand = "bank__v1__command";
    public const string BankOperationResult = "bank__v1__operation-result";

    public static readonly string[] All = [FraudCheckCommand, FraudCheckResult, NotificationCommand, BankCommand, BankOperationResult];

    /// <summary>Топик недоставленных: сюда слушатель откладывает сообщения не по контракту из топика <paramref name="topic"/>.</summary>
    public static string DeadLetter(string topic) => topic + "__dlq";

    /// <summary>
    /// Группа потребителей — <c>&lt;домен читателя&gt;__&lt;домен топика&gt;__&lt;тип&gt;</c>, своя на каждый топик:
    /// <c>payment__bank__operation-result</c>.
    /// </summary>
    public static string ConsumerGroup(string consumer, string topic)
    {
        var parts = topic.Split("__");
        if (parts.Length != 3) throw new ArgumentException($"топик {topic} назван не по конвенции", nameof(topic));
        return $"{consumer}__{parts[0]}__{parts[2]}";
    }
}
