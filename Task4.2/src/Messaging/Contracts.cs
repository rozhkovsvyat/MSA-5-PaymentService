namespace Messaging;

/// <summary>Команда FraudCheck Service.</summary>
/// <param name="Type">REQUEST_FRAUD_CHECK, REQUEST_EXTERNAL_CHECK или RECORD_REVIEW_DECISION.</param>
/// <param name="AnswerBy">Срок ответа: позже него ответ проверки процессу уже не нужен.</param>
/// <param name="ReviewDecision">Решение оператора для RECORD_REVIEW_DECISION: ALLOW или DENY.</param>
/// <param name="Emulate">Как ведут себя заглушки провайдеров на этом платеже; у настоящих интеграций такого поля нет.</param>
public sealed record FraudCheckCommand(
    string Type, string PaymentId, string ClientId, string CounterpartyId, decimal Amount, string Currency,
    DateTimeOffset? AnswerBy = null, string? ReviewDecision = null, ProviderBehaviour? Emulate = null)
{
    public const string RequestFraudCheck = "REQUEST_FRAUD_CHECK";
    public const string RequestExternalCheck = "REQUEST_EXTERNAL_CHECK";
    public const string RecordReviewDecision = "RECORD_REVIEW_DECISION";
}

/// <param name="Fraud">ALLOW | DENY | MANUAL | SILENT | LATE_DENY и LATE_MANUAL (запрет или ручная проверка через 2 с после срока ответа).</param>
/// <param name="Aml">ALLOW | DENY | SILENT.</param>
/// <param name="Limits">Лимиты и GeoRisk: ALLOW | DENY | SILENT.</param>
/// <param name="ExternalDelay">Задержка ответа внешних провайдеров, ISO 8601. Если она больше срока, итог приходит после него.</param>
/// <param name="FraudDelay">Задержка ответа антифрода с момента получения команды, ISO 8601: может быть и больше срока.</param>
/// <param name="FraudDuplicates">Сколько раз антифрод повторно публикует тот же ответ — как отправитель, не дождавшийся подтверждения Kafka.</param>
public sealed record ProviderBehaviour(string Fraud = "ALLOW", string Aml = "ALLOW", string Limits = "ALLOW", string? ExternalDelay = null,
    string? FraudDelay = null, int FraudDuplicates = 0);

/// <summary>Ответ FraudCheck Service на проверку.</summary>
/// <param name="Type">FRAUD_CHECKED или EXTERNAL_CHECKED.</param>
/// <param name="Decision">
/// Антифрод: ALLOW, DENY или MANUAL. Внешние проверки: итог ALLOW или DENY; <c>null</c>, если к сроку ответили не все
/// провайдеры и запрета нет.
/// </param>
/// <param name="AmlSource">provider — ответил AML-провайдер, cache — последний известный результат, none — ответа нет.</param>
public sealed record FraudCheckResult(
    string Type, string PaymentId, string? Decision, string? Aml = null, string? AmlSource = null, string? LimitsAndGeo = null)
{
    public const string FraudChecked = "FRAUD_CHECKED";
    public const string ExternalChecked = "EXTERNAL_CHECKED";
}

/// <summary>Команда Notification Service. Повтор с тем же ключом второй раз не доставляется.</summary>
/// <param name="EmulateFailures">Сколько раз подряд заглушка канала доставки откажет.</param>
public sealed record NotificationCommand(string Key, string PaymentId, string Recipient, string Text, int EmulateFailures = 0);

/// <summary>Команда или запрос сервису интеграции с банком. Результат приходит с тем же CorrelationId.</summary>
/// <param name="IdempotencyKey">Ключ операции в банке, paymentId:STEP: банк выполняет операцию с одним ключом один раз.</param>
/// <param name="ExecuteBefore">После этого момента операцию исполнять нельзя: шлюз не отправит её в банк, банк — не проведёт.</param>
public sealed record BankCommand(
    string CorrelationId, string Operation, string PaymentId, string IdempotencyKey,
    decimal? Amount = null, string? Currency = null, string? CounterpartyId = null,
    DateTimeOffset? ExecuteBefore = null, BankBehaviour? Emulate = null);

public static class BankOperation
{
    public const string Hold = "HOLD";
    public const string CancelHold = "CANCEL_HOLD";
    public const string Transfer = "TRANSFER";
    public const string Release = "RELEASE";
    public const string Refund = "REFUND";
    public const string DebitCounterparty = "DEBIT_COUNTERPARTY";
    public const string TransferStatus = "TRANSFER_STATUS";
    public const string RefundStatus = "REFUND_STATUS";

    public static bool IsKnown(string operation) =>
        operation is Hold or CancelHold or Transfer or Release or Refund or DebitCounterparty or TransferStatus or RefundStatus;
}

/// <summary>Как ведёт себя заглушка банка на этом платеже; у настоящего банка такого поля нет.</summary>
/// <param name="Hold">OK | DECLINE | LOST (заморожено, ответ потерян) | LATE (запрос дошёл до банка уже после отмены).</param>
/// <param name="Transfer">
/// OK | DECLINE | LOST (переведено, ответ потерян) | NOT_RECEIVED (запрос не дошёл до банка) |
/// SLOW_ANSWER (переведено сразу, ответ уходит через 4 с).
/// </param>
/// <param name="ReleaseFailures">Сколько раз подряд банк не ответит на разморозку.</param>
/// <param name="Refund">OK | DECLINE (по старым реквизитам) | LOST.</param>
/// <param name="RefundNotReceived">Сколько отправок возврата подряд не дойдёт до банка.</param>
/// <param name="SellerBalance">Баланс продавца для удержания возврата.</param>
public sealed record BankBehaviour(
    string Hold = "OK", string Transfer = "OK", int ReleaseFailures = 0, string Refund = "OK", int RefundNotReceived = 0,
    decimal SellerBalance = 1_000_000m);

/// <summary>Результат операции в банке от сервиса интеграции.</summary>
/// <param name="Status">Одно из значений <see cref="BankStatus"/>.</param>
/// <param name="Amount">Для DEBIT_COUNTERPARTY — сколько списано с продавца.</param>
/// <param name="AskedAt">
/// Когда шлюз обратился к банку. Ответ на запрос статуса описывает банк на этот момент, а не на момент,
/// когда результат прочитан из Kafka.
/// </param>
public sealed record BankOperationResult(
    string CorrelationId, string Operation, string PaymentId, string IdempotencyKey, string Status, DateTimeOffset AskedAt,
    decimal? Amount = null, string? Detail = null);

public static class BankStatus
{
    /// <summary>Операция выполнена; для запроса статуса — операция в банке выполнена.</summary>
    public const string Fulfilled = "FULFILLED";
    /// <summary>Банк отказал; для запроса статуса — банк операцию отклонил; для разморозки — сумма уже списана переводом.</summary>
    public const string Rejected = "REJECTED";
    /// <summary>Запрос ушёл в банк, ответа нет: операция могла пройти.</summary>
    public const string Unknown = "UNKNOWN";
    /// <summary>Банк недоступен, операция точно не выполнена: можно повторить.</summary>
    public const string Failed = "FAILED";
    /// <summary>
    /// Срок исполнения истёк, банк операцию по ключу не знает, в банк она не отправлена. Окончательно «не выполнена»
    /// её признаёт только уточнение статуса после срока с запасом.
    /// </summary>
    public const string Expired = "EXPIRED";
    /// <summary>Запрос статуса: банк такой операции не знает.</summary>
    public const string NotFound = "NOT_FOUND";

    public static bool IsKnown(string status) => status is Fulfilled or Rejected or Unknown or Failed or Expired or NotFound;
}
