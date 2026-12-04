using System.Collections.Concurrent;
using Messaging;

namespace PaymentService.Process;

/// <summary>
/// Как заглушки банка, провайдеров проверок и канала уведомлений ведут себя на конкретном платеже. Приходит
/// в переменной процесса <c>emulate</c> и уходит дальше в командах; у настоящих интеграций такого параметра нет.
/// </summary>
public sealed record StandInScenario
{
    public string Start { get; init; } = "OK";         // OK | LOST (Zeebe принял сообщение о старте, ответ до сервиса не дошёл)
    public string Hold { get; init; } = "OK";          // OK | DECLINE | LOST | LATE (запрос дошёл до банка уже после отмены)
    public string Fraud { get; init; } = "ALLOW";      // ALLOW | DENY | MANUAL | SILENT | LATE_DENY, LATE_MANUAL (ответ через 2 с после срока)
    public string Aml { get; init; } = "ALLOW";        // ALLOW | DENY | SILENT
    public string Limits { get; init; } = "ALLOW";     // лимиты и GeoRisk: ALLOW | DENY | SILENT
    public string? ExternalDelay { get; init; }        // задержка ответа внешних проверок, ISO 8601
    public string? FraudDelay { get; init; }           // задержка ответа антифрода, ISO 8601
    public int FraudDuplicates { get; init; }          // сколько раз антифрод повторит тот же ответ
    public string Transfer { get; init; } = "OK";      // OK | DECLINE | LOST | NOT_RECEIVED (запрос не дошёл до банка) | SLOW_ANSWER (ответ через 4 с)
    public int ReleaseFailures { get; init; }          // сколько раз подряд банк не ответит на разморозку
    public int NotifyFailures { get; init; }           // сколько раз подряд Notification Service не примет уведомление
    public string Refund { get; init; } = "OK";        // OK | DECLINE (по старым реквизитам) | LOST
    public int RefundNotReceived { get; init; }        // сколько отправок возврата подряд не дойдёт до банка
    public decimal SellerBalance { get; init; } = 1_000_000m; // баланс продавца в банке для удержания возврата

    public ProviderBehaviour Providers() => new(Fraud, Aml, Limits, ExternalDelay, FraudDelay, FraudDuplicates);

    public BankBehaviour Bank() => new(Hold, Transfer, ReleaseFailures, Refund, RefundNotReceived, SellerBalance);
}

public sealed class StandInScenarios
{
    private readonly ConcurrentDictionary<string, StandInScenario> byPayment = new();

    public void Remember(string paymentId, StandInScenario scenario) => byPayment[paymentId] = scenario;

    public StandInScenario For(string paymentId) => byPayment.GetValueOrDefault(paymentId) ?? new StandInScenario();
}

/// <summary>Запоминает сценарий платежа из переменных задачи: с ним уходят команды заглушкам.</summary>
public sealed class StandInScenarioObserver(StandInScenarios scenarios) : IJobObserver
{
    public void Observe(JobContext job)
    {
        if (job.String("paymentId") is { } paymentId)
            scenarios.Remember(paymentId, job.Get<StandInScenario>("emulate") ?? new StandInScenario());
    }
}
