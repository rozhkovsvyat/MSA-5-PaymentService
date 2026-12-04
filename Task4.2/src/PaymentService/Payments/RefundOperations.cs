using Messaging;

namespace PaymentService.Payments;

public sealed class RefundNotAllowedException(string message) : Exception(message);

/// <summary>
/// Возврат постфактум: деньги клиенту после перевода продавцу и удержание суммы с продавца.
/// Только для проведённого платежа и не больше одного возврата на платёж. Деньги двигаются через журнал:
/// возврат — по ключу paymentId:REFUND_TO_CLIENT:попытка, удержание — paymentId:RECOVER_FROM_COUNTERPARTY.
/// </summary>
public sealed class RefundOperations(PaymentStore payments, RefundStore refunds, PaymentSettings settings)
{
    public const string RefundStep = "REFUND_TO_CLIENT";
    public const string RecoverStep = "RECOVER_FROM_COUNTERPARTY";

    public static string RefundKey(string paymentId, int attempt) => $"{paymentId}:{RefundStep}:{attempt}";

    public int MaxUnexecutedSends => settings.MaxUnexecutedRefundSends;

    public Task<Refund?> GetAsync(string paymentId, CancellationToken ct) => refunds.GetAsync(paymentId, ct);

    /// <summary>Закрепляет возврат за экземпляром процесса; если возврат уже ведёт другой экземпляр, текущий — дубликат.</summary>
    public Task<long?> SetProcessKeyAsync(string paymentId, long processInstanceKey, CancellationToken ct) =>
        refunds.SetProcessKeyAsync(paymentId, processInstanceKey, ct);

    /// <summary>Можно ли начинать возврат: платёж проведён, а возврата по нему ещё не было.</summary>
    /// <exception cref="RefundNotAllowedException">Возврат невозможен.</exception>
    public async Task EnsureRefundableAsync(string paymentId, CancellationToken ct)
    {
        var payment = await payments.GetAsync(paymentId, ct) ?? throw new RefundNotAllowedException($"платёж {paymentId} не найден");
        if (payment.Status != PaymentStatus.Completed)
            throw new RefundNotAllowedException($"платёж {paymentId} в состоянии {payment.Status}, вернуть можно только проведённый");
        if (await refunds.GetAsync(paymentId, ct) is { Status: RefundStatus.Refunded })
            throw new RefundNotAllowedException($"по платежу {paymentId} возврат уже выполнен");
    }

    /// <returns><c>false</c>, если возврат по платежу уже зарегистрирован.</returns>
    public async Task<bool> CreateAsync(string paymentId, CancellationToken ct)
    {
        var payment = await payments.GetAsync(paymentId, ct) ?? throw new RefundNotAllowedException($"платёж {paymentId} не найден");
        if (payment.Status != PaymentStatus.Completed)
            throw new RefundNotAllowedException($"платёж {paymentId} в состоянии {payment.Status}, вернуть можно только проведённый");
        return await refunds.InsertAsync(paymentId, ct);
    }

    /// <summary>Номер следующей попытки, если банк отклонил возврат и клиента попросили указать новые реквизиты.</summary>
    /// <exception cref="RefundNotAllowedException">Новые реквизиты сейчас не ждут.</exception>
    public async Task<int> NextAttemptForNewDetailsAsync(string paymentId, CancellationToken ct)
    {
        var refund = await refunds.GetAsync(paymentId, ct);
        if (refund?.Status != RefundStatus.DetailsRequested)
            throw new RefundNotAllowedException($"по платежу {paymentId} новые реквизиты не запрашивались");
        return refund.Attempt + 1;
    }

    /// <summary>
    /// Возврат денег клиенту — точка невозврата процесса возврата. Попытка уходит в банк один раз: если она уже
    /// отправлялась, а итог не записан, итог узнаёт только уточнение статуса.
    /// </summary>
    public async Task<BankStep<RefundOutcome>> BeginRefundAsync(string paymentId, int attempt, TimeSpan? window, CancellationToken ct)
    {
        var key = RefundKey(paymentId, attempt);
        if (await payments.FindOperationAsync(key, ct) is { } recorded)
        {
            var done = Enum.Parse<RefundResult>(recorded) == RefundResult.Done;
            await refunds.TransitionAsync(paymentId, done ? RefundStatus.Refunded : RefundStatus.DetailsRequested, ct: ct);
            return BankStep<RefundOutcome>.Done(done ? RefundOutcome.Done : RefundOutcome.Declined, replayed: true);
        }
        var refund = await refunds.GetAsync(paymentId, ct) ?? throw new RefundNotAllowedException($"по платежу {paymentId} возврат не зарегистрирован");
        if (attempt > refund.Attempt)
        {
            await refunds.TransitionAsync(paymentId, RefundStatus.Requested, attempt: attempt, clearDeadline: true, ct: ct);
            refund = refund with { Attempt = attempt, RefundDeadline = null };
        }
        if (refund.RefundDeadline is not null)
        {
            await refunds.TransitionAsync(paymentId, RefundStatus.StatusUnknown, ct: ct);
            return BankStep<RefundOutcome>.Done(RefundOutcome.Unknown, replayed: true);
        }

        var payment = (await payments.GetAsync(paymentId, ct))!;
        var executeBefore = DateTimeOffset.UtcNow + (window ?? settings.TransferExecutionWindow);
        if (!await refunds.TransitionAsync(paymentId, RefundStatus.Refunding, refundDeadline: executeBefore, ct: ct))
            throw new RefundNotAllowedException($"возврат по платежу {paymentId} в состоянии {refund.Status}, деньги не отправляются");
        return BankStep<RefundOutcome>.Ask(new BankRequest(BankOperation.Refund, key, payment.Amount, payment.Currency, ExecuteBefore: executeBefore));
    }

    public async Task<RefundOutcome> ApplyRefundResultAsync(string paymentId, int attempt, string status, CancellationToken ct)
    {
        var key = RefundKey(paymentId, attempt);
        switch (status)
        {
            case BankStatus.Fulfilled:
                await refunds.RecordAsync(key, paymentId, RefundStep, nameof(RefundResult.Done), RefundStatus.Refunded, ct);
                return RefundOutcome.Done;
            case BankStatus.Rejected:
                await refunds.RecordAsync(key, paymentId, RefundStep, nameof(RefundResult.Declined), RefundStatus.DetailsRequested, ct);
                return RefundOutcome.Declined;
            default:
                await refunds.TransitionAsync(paymentId, RefundStatus.StatusUnknown, ct: ct);
                return RefundOutcome.Unknown;
        }
    }

    /// <summary>Уточнение статуса возврата: итог из журнала или запрос статуса в банк.</summary>
    public async Task<BankStep<RefundResult>> BeginRefundStatusAsync(string paymentId, int attempt, CancellationToken ct)
    {
        var key = RefundKey(paymentId, attempt);
        if (await payments.FindOperationAsync(key, ct) is { } recorded)
        {
            var replayed = Enum.Parse<RefundResult>(recorded);
            if (replayed == RefundResult.Done) await refunds.TransitionAsync(paymentId, RefundStatus.Refunded, ct: ct);
            return BankStep<RefundResult>.Done(replayed, replayed: true);
        }
        // эта отправка уже признана неисполненной: задачу выдали повторно или её повторил дежурный после инцидента
        if (await refunds.GetAsync(paymentId, ct) is { Status: RefundStatus.Requested, RefundDeadline: null })
            return BankStep<RefundResult>.Done(RefundResult.NotExecuted, replayed: true);
        return BankStep<RefundResult>.Ask(new BankRequest(BankOperation.RefundStatus, key));
    }

    /// <returns>
    /// <c>null</c>, пока банк не нашёл возврат, а срок исполнения с запасом не истёк. <see cref="RefundResult.NotExecuted"/> —
    /// возврат точно не выполнен, его можно отправить снова с тем же ключом.
    /// </returns>
    /// <param name="askedAt">Когда банк спросили о возврате: «не найден» окончателен, только если спросили после срока с запасом.</param>
    /// <exception cref="BankUnavailableException">Банк не ответил на запрос статуса.</exception>
    public async Task<RefundResult?> ApplyRefundStatusAsync(string paymentId, int attempt, string status, DateTimeOffset askedAt,
        TimeSpan? clockSkewMargin, CancellationToken ct)
    {
        var key = RefundKey(paymentId, attempt);
        switch (status)
        {
            case BankStatus.Fulfilled:
                await refunds.RecordAsync(key, paymentId, RefundStep, nameof(RefundResult.Done), RefundStatus.Refunded, ct);
                return RefundResult.Done;
            case BankStatus.Rejected:
                // отказ записывается в журнал, состояние меняет повторный шаг возврата, который возьмёт итог из журнала
                await refunds.RecordAsync(key, paymentId, RefundStep, nameof(RefundResult.Declined), null, ct);
                return RefundResult.Declined;
            case BankStatus.NotFound:
                var deadline = (await refunds.GetAsync(paymentId, ct))?.RefundDeadline;
                if (deadline is null || askedAt < deadline + (clockSkewMargin ?? settings.ClockSkewMargin)) return null;
                await refunds.MarkNotExecutedAsync(paymentId, ct);
                return RefundResult.NotExecuted;
            default: throw new BankUnavailableException("банк не ответил на запрос статуса возврата");
        }
    }

    /// <returns><c>true</c>, если банк не исполнил возврат столько раз подряд, что дальше нужен дежурный.</returns>
    public Task<bool> UnexecutedLimitReachedAsync(string paymentId, CancellationToken ct) =>
        refunds.TakeUnexecutedLimitAsync(paymentId, settings.MaxUnexecutedRefundSends, ct);

    /// <summary>Удержать сумму возврата с баланса продавца. Не хватило — остаток записывается в долг продавца.</summary>
    public async Task<BankStep<RecoveryResult>> BeginRecoverAsync(string paymentId, CancellationToken ct)
    {
        var key = PaymentOperations.Key(paymentId, RecoverStep);
        if (await payments.FindOperationAsync(key, ct) is not null)
        {
            var refund = (await refunds.GetAsync(paymentId, ct))!;
            return BankStep<RecoveryResult>.Done(new RecoveryResult(refund.RecoveredAmount ?? 0, refund.DebtAmount ?? 0), replayed: true);
        }
        var payment = (await payments.GetAsync(paymentId, ct))!;
        return BankStep<RecoveryResult>.Ask(
            new BankRequest(BankOperation.DebitCounterparty, key, payment.Amount, payment.Currency, payment.CounterpartyId));
    }

    /// <param name="debited">Сколько банк списал с баланса продавца.</param>
    /// <exception cref="BankUnavailableException">Банк не ответил.</exception>
    public async Task<RecoveryResult> ApplyRecoverResultAsync(string paymentId, string status, decimal? debited, CancellationToken ct)
    {
        if (status != BankStatus.Fulfilled || debited is null) throw new BankUnavailableException("банк не ответил на удержание с продавца");
        var payment = (await payments.GetAsync(paymentId, ct))!;
        var result = new RecoveryResult(debited.Value, payment.Amount - debited.Value);
        await refunds.RecordRecoveryAsync(PaymentOperations.Key(paymentId, RecoverStep), paymentId, result, ct);
        return result;
    }
}
