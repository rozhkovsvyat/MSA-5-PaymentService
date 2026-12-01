using System.Diagnostics;
using Messaging;
using PaymentService.FraudCheck;
using PaymentService.Payments;

namespace PaymentService.Process;

/// <summary>
/// Проверки платежа. Шаг отправляет FraudCheck Service команду, ответа ждёт процесс: срок считает таймер от момента,
/// когда команда отправлена. Пока обработчики не работают, команды не уходят и без проверки ничего не проводится.
/// </summary>
public sealed class CheckSteps(IMessagePublisher bus, CheckDecisions decisions, PaymentOperations payments, StandInScenarios scenarios,
    LateManualReviews lateManualReviews, ResultListeners results, ProcessSettings settings, ILogger<CheckSteps> log)
{
    private static readonly TimeSpan DecisionPollPause = TimeSpan.FromMilliseconds(50);

    [JobType("REQUEST_FRAUD_CHECK")]
    public async Task<StepResult> RequestFraudCheck(JobContext job, CancellationToken ct)
    {
        await payments.MarkChecksStartedAsync(job.PaymentId, ct);
        await bus.PublishAsync(Topics.FraudCheckCommand, job.PaymentId, Command(job, FraudCheckCommand.RequestFraudCheck), ct);
        log.LogInformation("{PaymentId} REQUEST_FRAUD_CHECK: команда антифроду отправлена, срок ответа {Timeout} с",
            job.PaymentId, settings.CheckTimeout.TotalSeconds);
        return new StepResult.Done();
    }

    [JobType("REQUEST_EXTERNAL_CHECK")]
    public async Task<StepResult> RequestExternalCheck(JobContext job, CancellationToken ct)
    {
        await payments.MarkChecksStartedAsync(job.PaymentId, ct);
        await bus.PublishAsync(Topics.FraudCheckCommand, job.PaymentId, Command(job, FraudCheckCommand.RequestExternalCheck), ct);
        log.LogInformation("{PaymentId} REQUEST_EXTERNAL_CHECK: команда внешних проверок отправлена, срок ответа {Timeout} с",
            job.PaymentId, settings.CheckTimeout.TotalSeconds);
        return new StepResult.Done();
    }

    [JobType("RECORD_REVIEW_DECISION")]
    public async Task<StepResult> RecordReviewDecision(JobContext job, CancellationToken ct)
    {
        var decision = job.String("reviewDecision") ?? throw new InvalidOperationException("нет решения оператора");
        await decisions.SaveAsync(job.PaymentId, CheckDecisions.Fraud, decision, ct);
        await bus.PublishAsync(Topics.FraudCheckCommand, job.PaymentId,
            Command(job, FraudCheckCommand.RecordReviewDecision) with { AnswerBy = null, ReviewDecision = decision }, ct);
        log.LogInformation("{PaymentId} RECORD_REVIEW_DECISION: решение оператора {Decision} отправлено в FraudCheck", job.PaymentId, decision);
        return new StepResult.Done();
    }

    /// <summary>Перед переводом после cut-off: не пришёл ли запрет позже срока. Опоздавший ответ ждём недолго.</summary>
    [JobType("RECHECK_DECISIONS")]
    public async Task<StepResult> RecheckDecisions(JobContext job, CancellationToken ct)
    {
        await payments.MarkCutOffApprovedAsync(job.PaymentId, ct);
        // ответ, который уже лежит в Kafka, должен попасть в таблицу до сверки: отставший слушатель не пропустит запрет
        if (!await results.Checks.WaitProcessedAsync(settings.RecheckTimeout, ct))
            return new StepResult.RetryLater("ответы проверок из Kafka ещё не дочитаны, сверка ждёт", settings.RetryBackoff);
        var clock = Stopwatch.StartNew();
        IReadOnlyDictionary<string, string> known;
        while (true)
        {
            known = await decisions.GetAsync(job.PaymentId, ct);
            var answered = known.ContainsKey(CheckDecisions.Fraud) && known.ContainsKey(CheckDecisions.External);
            if (known.Values.Contains("DENY") || answered || clock.Elapsed >= settings.RecheckTimeout) break;
            await Task.Delay(DecisionPollPause, ct);
        }

        var fraud = known.GetValueOrDefault(CheckDecisions.Fraud);
        var external = known.GetValueOrDefault(CheckDecisions.External);
        if (fraud == "DENY" || external == "DENY")
        {
            log.LogWarning("{PaymentId} RECHECK_DECISIONS: после cut-off пришёл запрет ({Source}) → отказ до перевода",
                job.PaymentId, fraud == "DENY" ? "антифрод" : "внешние проверки");
            return fraud == "DENY"
                ? new StepResult.Done(new { recheckDenied = true, fraudDecision = "DENY" })
                : new StepResult.Done(new { recheckDenied = true, externalDecision = "DENY" });
        }
        log.LogInformation("{PaymentId} RECHECK_DECISIONS: запретов нет (антифрод {Fraud}, внешние {External}) → проводим",
            job.PaymentId, fraud ?? "без решения", external ?? "без решения");
        // антифрод попросил оператора, но процесс этого ответа уже не дождался
        if (fraud == "MANUAL" && job.String("fraudDecision") == "CUT_OFF") await lateManualReviews.NotifySecurityAsync(job.PaymentId, ct);
        return new StepResult.Done(new { recheckDenied = false });
    }

    private FraudCheckCommand Command(JobContext job, string type) =>
        new(type, job.PaymentId, job.String("clientId")!, job.String("counterpartyId")!, job.Get<decimal>("amount"), job.String("currency")!,
            DateTimeOffset.UtcNow + settings.CheckTimeout, Emulate: scenarios.For(job.PaymentId).Providers());
}
