using Messaging;
using PaymentService.Payments;

namespace PaymentService.Process;

/// <summary>
/// Шаги процесса, которые выполняет сам Payment Service: платёж и движение денег. Денежный шаг отправляет команду
/// сервису интеграции с банком, а продолжается, когда приходит её результат.
/// </summary>
public sealed class PaymentSteps(PaymentOperations payments, BankGateway bank, LateDenials lateDenials, ProcessSettings settings,
    ILogger<PaymentSteps> log)
{
    // как часто разморозка переспрашивает банк, пока итог перевода не известен
    private static readonly TimeSpan TransferOutcomePause = TimeSpan.FromSeconds(5);

    [JobType("CREATE_PAYMENT")]
    public async Task<StepResult> CreatePayment(JobContext job, CancellationToken ct)
    {
        var payment = new NewPayment(job.PaymentId, job.String("clientId")!, job.String("counterpartyId")!,
            job.Get<decimal>("amount"), job.String("currency")!, job.Get<DateTimeOffset>("acceptedAt"));
        if (await payments.SetProcessKeyAsync(payment.PaymentId, job.ProcessInstanceKey, ct) is { } owner && owner != job.ProcessInstanceKey)
        {
            log.LogError("{PaymentId} CREATE_PAYMENT: платёж уже ведёт процесс {Owner}, экземпляр {Duplicate} — дубликат, шаги не выполняются",
                payment.PaymentId, owner, job.ProcessInstanceKey);
            return new StepResult.Incident($"платёж {payment.PaymentId} уже ведёт процесс {owner}, этот экземпляр — дубликат");
        }
        var created = await payments.CreateAsync(payment, ct);
        log.LogInformation("{PaymentId} CREATE_PAYMENT: {Result}, {Amount} {Currency}, клиент {ClientId} → продавец {CounterpartyId}",
            payment.PaymentId, created ? "платёж создан" : "платёж уже создан (повтор)", payment.Amount, payment.Currency,
            payment.ClientId, payment.CounterpartyId);
        return new StepResult.Done();
    }

    [JobType("HOLD_FUNDS")]
    public async Task<StepResult> HoldFunds(JobContext job, CancellationToken ct)
    {
        var answerLost = await bank.AnswerLostAsync(job, ct);
        if (answerLost) log.LogWarning("{PaymentId} HOLD_FUNDS: результат заморозки не пришёл → отменяем её тем же ключом", job.PaymentId);
        return await HoldNextAsync(job, await payments.BeginHoldAsync(job.PaymentId, answerLost, ct), ct);
    }

    [BankResult("HOLD_FUNDS")]
    public async Task<StepResult> OnHoldResult(JobContext job, BankOperationResult result, CancellationToken ct)
    {
        if (result is { Operation: BankOperation.Hold, Status: not (BankStatus.Fulfilled or BankStatus.Rejected) })
            log.LogWarning("{PaymentId} HOLD_FUNDS: ответ банка потерян → отменяем заморозку тем же ключом", job.PaymentId);
        try
        {
            return await HoldNextAsync(job, await payments.ApplyHoldResultAsync(job.PaymentId, result.Operation, result.Status, ct), ct);
        }
        catch (BankUnavailableException e)
        {
            // отмена заморозки не подтверждена: повтор задачи снова отменяет заморозку, а не замораживает
            await bank.KeepAnswerLostAsync(job, ct);
            return new StepResult.Retry(e.Message);
        }
    }

    private async Task<StepResult> HoldNextAsync(JobContext job, BankStep<HoldResult> step, CancellationToken ct)
    {
        if (step.Request is { } request) return await bank.AskAsync(job, request, ct);
        switch (step.Outcome)
        {
            case HoldResult.Declined:
                log.LogInformation("{PaymentId} HOLD_FUNDS: банк отказал в заморозке — не хватает денег", job.PaymentId);
                return new StepResult.BpmnError("FUNDS_HOLD_DECLINED", "Не хватает денег", new { rejectReason = "INSUFFICIENT_FUNDS" });
            case HoldResult.Cancelled:
                log.LogWarning("{PaymentId} HOLD_FUNDS: заморозка отменена, платёж не подтверждён → отказ", job.PaymentId);
                return new StepResult.BpmnError("FUNDS_HOLD_DECLINED", "Заморозка не подтверждена", new { rejectReason = "HOLD_NOT_CONFIRMED" });
            default:
                log.LogInformation("{PaymentId} HOLD_FUNDS: деньги заморожены на счёте клиента{Replay}", job.PaymentId, Replay(step.Replayed));
                return new StepResult.Done();
        }
    }

    [JobType("TRANSFER_TO_COUNTERPARTY")]
    public async Task<StepResult> Transfer(JobContext job, CancellationToken ct)
    {
        await bank.AnswerLostAsync(job, ct);
        BankStep<TransferOutcome> step;
        try
        {
            step = await payments.BeginTransferAsync(job.PaymentId, job.Duration("transferExecutionWindow"), ct);
        }
        catch (PaymentNotApprovedException e)
        {
            return new StepResult.Incident(e.Message);
        }
        if (step.Request is { } request) return await bank.AskAsync(job, request, ct);
        return await TransferOutcomeAsync(job, step.Outcome!.Value, step.Replayed, ct);
    }

    [BankResult("TRANSFER_TO_COUNTERPARTY")]
    public async Task<StepResult> OnTransferResult(JobContext job, BankOperationResult result, CancellationToken ct) =>
        await TransferOutcomeAsync(job, await payments.ApplyTransferResultAsync(job.PaymentId, result.Status, ct), false, ct);

    private async Task<StepResult> TransferOutcomeAsync(JobContext job, TransferOutcome outcome, bool replayed, CancellationToken ct)
    {
        switch (outcome)
        {
            case TransferOutcome.Done:
                var payment = await payments.GetAsync(job.PaymentId, ct);
                log.LogInformation("{PaymentId} TRANSFER_TO_COUNTERPARTY: деньги списаны и переведены продавцу{CutOff}, платёж проведён за {Elapsed} мс от приёма{Replay}",
                    job.PaymentId, job.Flag("cutOff") ? " (по cut-off)" : "", ElapsedMs(payment), Replay(replayed));
                await lateDenials.RefundIfDeniedAsync(job.PaymentId, ct);
                return new StepResult.Done(new { transferStatus = "DONE" });
            case TransferOutcome.Declined:
                log.LogInformation("{PaymentId} TRANSFER_TO_COUNTERPARTY: банк отклонил перевод, деньги остаются замороженными", job.PaymentId);
                return new StepResult.BpmnError("TRANSFER_DECLINED", "Перевод отклонён");
            default:
                log.LogWarning("{PaymentId} TRANSFER_TO_COUNTERPARTY: {Reason} — перевод повторно не отправляем, уточняем статус", job.PaymentId,
                    replayed ? "перевод уже уходил в банк, итог не записан" : "ответ банка потерян");
                return new StepResult.BpmnError("TRANSFER_STATUS_UNKNOWN", "Ответ о переводе потерян");
        }
    }

    [JobType("CHECK_TRANSFER_STATUS")]
    public async Task<StepResult> CheckTransferStatus(JobContext job, CancellationToken ct)
    {
        await bank.AnswerLostAsync(job, ct);
        var step = await payments.BeginTransferStatusAsync(job.PaymentId, ct);
        if (step.Request is { } request) return await bank.AskAsync(job, request, ct);
        return await TransferStatusOutcomeAsync(job, step.Outcome!.Value, ct);
    }

    [BankResult("CHECK_TRANSFER_STATUS")]
    public async Task<StepResult> OnTransferStatusResult(JobContext job, BankOperationResult result, CancellationToken ct)
    {
        try
        {
            var status = await payments.ApplyTransferStatusAsync(job.PaymentId, result.Status, result.AskedAt, job.Duration("clockSkewMargin"), ct);
            if (status is null)
                return new StepResult.RetryLater("банк ещё не нашёл перевод, срок исполнения не истёк", settings.RetryBackoff);
            return await TransferStatusOutcomeAsync(job, status.Value, ct);
        }
        catch (BankUnavailableException e)
        {
            return new StepResult.Retry(e.Message);
        }
    }

    private async Task<StepResult> TransferStatusOutcomeAsync(JobContext job, TransferResult status, CancellationToken ct)
    {
        if (status == TransferResult.Done)
        {
            var payment = await payments.GetAsync(job.PaymentId, ct);
            log.LogInformation("{PaymentId} CHECK_TRANSFER_STATUS: перевод прошёл, платёж проведён за {Elapsed} мс от приёма",
                job.PaymentId, ElapsedMs(payment));
            await lateDenials.RefundIfDeniedAsync(job.PaymentId, ct);
            return new StepResult.Done(new { transferStatus = "DONE" });
        }
        log.LogInformation("{PaymentId} CHECK_TRANSFER_STATUS: {Reason}, деньги остаются замороженными", job.PaymentId,
            status == TransferResult.NotExecuted ? "срок исполнения истёк, банк перевод не нашёл — не выполнен" : "банк отклонил перевод");
        return new StepResult.Done(new { transferStatus = "DECLINED", rejectReason = "TRANSFER_DECLINED" });
    }

    [JobType("RELEASE_FUNDS")]
    public async Task<StepResult> ReleaseFunds(JobContext job, CancellationToken ct)
    {
        await bank.AnswerLostAsync(job, ct);
        try
        {
            return await ReleaseNextAsync(job, await payments.BeginReleaseAsync(job.PaymentId, ct), ct);
        }
        catch (TransferCompletedException e)
        {
            return new StepResult.Incident(e.Message);
        }
    }

    [BankResult("RELEASE_FUNDS")]
    public async Task<StepResult> OnReleaseResult(JobContext job, BankOperationResult result, CancellationToken ct)
    {
        try
        {
            return await ReleaseNextAsync(job,
                await payments.ApplyReleaseResultAsync(job.PaymentId, result.Operation, result.Status, result.AskedAt,
                    job.Duration("clockSkewMargin"), ct), ct);
        }
        catch (TransferMayHaveHappenedException)
        {
            return new StepResult.RetryLater("перевод уходил в банк, его итог ещё не известен — разморозка ждёт", TransferOutcomePause);
        }
        catch (TransferCompletedException e)
        {
            return new StepResult.Incident(e.Message);
        }
        catch (ReleaseRefusedException e)
        {
            log.LogError("{PaymentId} RELEASE_FUNDS: {Reason}", job.PaymentId, e.Message);
            return new StepResult.Incident(e.Message);
        }
        catch (BankUnavailableException e)
        {
            return new StepResult.Retry(e.Message);
        }
    }

    private async Task<StepResult> ReleaseNextAsync(JobContext job, BankStep<ReleaseResult> step, CancellationToken ct)
    {
        if (step.Request is { } request) return await bank.AskAsync(job, request, ct);
        log.LogInformation("{PaymentId} RELEASE_FUNDS: деньги разморожены, клиент снова может ими пользоваться{Replay}",
            job.PaymentId, Replay(step.Replayed));
        return new StepResult.Done();
    }

    [JobType("REJECT_PAYMENT")]
    public async Task<StepResult> RejectPayment(JobContext job, CancellationToken ct)
    {
        var reason = job.String("rejectReason");
        await payments.RejectAsync(job.PaymentId, reason, ct);
        log.LogInformation("{PaymentId} REJECT_PAYMENT: платёж отклонён, причина {Reason}", job.PaymentId, reason);
        return new StepResult.Done();
    }

    private static string Replay(bool replayed) => replayed ? " (повтор: результат из журнала операций)" : "";

    private static long ElapsedMs(Payment? payment) =>
        payment is null ? 0 : (long)(DateTimeOffset.UtcNow - payment.AcceptedAt).TotalMilliseconds;
}
