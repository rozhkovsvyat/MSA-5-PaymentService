using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Messaging;

namespace PaymentService.Payments;

public enum TransferOutcome { Done, Declined, Unknown }

public enum ReleaseResult { Released }

/// <param name="TransferExecutionWindow">Сколько банк может исполнять перевод после отправки.</param>
/// <param name="ClockSkewMargin">Запас на расхождение часов с банком: «не найден» значит «не выполнен» только после срока и этого запаса.</param>
/// <param name="MaxUnexecutedRefundSends">После скольких отправок возврата, которые банк не исполнил, шагу нужен дежурный.</param>
public sealed record PaymentSettings(TimeSpan TransferExecutionWindow, TimeSpan ClockSkewMargin, int MaxUnexecutedRefundSends = 3);

public sealed class TransferMayHaveHappenedException(string paymentId)
    : Exception($"перевод по платежу {paymentId} уходил в банк, его итог ещё не известен, разморозка запрещена");

public sealed class TransferCompletedException(string paymentId)
    : Exception($"перевод по платежу {paymentId} выполнен, разморозка невозможна");

/// <summary>Банк отказал в разморозке: сумма уже списана переводом. Повтор этого не изменит, журнал расходится с банком.</summary>
public sealed class ReleaseRefusedException(string paymentId, string? transfer)
    : Exception($"банк отказал в разморозке по платежу {paymentId}: сумма уже списана переводом продавцу, " +
                $"а в журнале перевод {transfer ?? "не записан"} — журнал расходится с банком, нужна сверка");

public sealed class PaymentNotApprovedException(string paymentId, string status)
    : Exception($"платёж {paymentId} в состоянии {status}, перевод не отправляется");

/// <summary>
/// Операции платежа, которые вызывают шаги процесса. Денежная операция идёт в два приёма: Begin готовит запрос
/// сервису интеграции с банком, Apply записывает его результат в журнал с ключом paymentId:STEP вместе со статусом
/// платежа. Повтор шага берёт итог из журнала и не создаёт второго эффекта.
/// </summary>
public sealed class PaymentOperations(PaymentStore store, PaymentSettings settings)
{
    public const string HoldStep = "HOLD_FUNDS";
    public const string TransferStep = "TRANSFER_TO_COUNTERPARTY";
    public const string ReleaseStep = "RELEASE_FUNDS";

    public static string Key(string paymentId, string step) => $"{paymentId}:{step}";

    public Task<bool> CreateAsync(NewPayment payment, CancellationToken ct) => store.InsertAsync(payment, ct);

    public Task<Payment?> GetAsync(string paymentId, CancellationToken ct) => store.GetAsync(paymentId, ct);

    public Task<IReadOnlyList<PaymentOperation>> OperationsAsync(string paymentId, CancellationToken ct) =>
        store.ListOperationsAsync(paymentId, ct);

    /// <summary>Регистрирует запрос маркетплейса по ключу идемпотентности вместе с отпечатком его содержимого.</summary>
    public Task<PaymentRequestRecord> RegisterRequestAsync(string requestKey, decimal amount, string currency,
        string clientId, string counterpartyId, string newPaymentId, CancellationToken ct)
    {
        var fingerprint = string.Join('|', amount.ToString("0.00", CultureInfo.InvariantCulture), currency, clientId, counterpartyId);
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(fingerprint)));
        return store.RegisterRequestAsync(requestKey, hash, newPaymentId, ct);
    }

    /// <summary>
    /// Закрепляет платёж за экземпляром процесса: дальше повтор запроса маркетплейса сообщение о старте не публикует.
    /// Возвращает экземпляр, за которым платёж закреплён; если это другой экземпляр, текущий — дубликат.
    /// </summary>
    public Task<long?> SetProcessKeyAsync(string paymentId, long processInstanceKey, CancellationToken ct) =>
        store.SetRequestProcessAsync(paymentId, processInstanceKey, ct);

    public Task<long?> FindProcessKeyAsync(string paymentId, CancellationToken ct) => store.FindProcessKeyAsync(paymentId, ct);

    public Task MarkChecksStartedAsync(string paymentId, CancellationToken ct) =>
        store.TransitionAsync(paymentId, PaymentStatus.Checking, ct: ct);

    public Task MarkManualReviewAsync(string paymentId, CancellationToken ct) =>
        store.TransitionAsync(paymentId, PaymentStatus.InManualReview, ct: ct);

    /// <summary>Платёж одобрен без ответа одной из проверок.</summary>
    public Task MarkCutOffApprovedAsync(string paymentId, CancellationToken ct) =>
        store.TransitionAsync(paymentId, PaymentStatus.CutOffApproved, cutOff: true, ct: ct);

    /// <summary>Заморозка суммы.</summary>
    /// <param name="answerLost">На запрос заморозки не пришёл ответ: заморозка отменяется по тому же ключу.</param>
    public async Task<BankStep<HoldResult>> BeginHoldAsync(string paymentId, bool answerLost, CancellationToken ct)
    {
        var key = Key(paymentId, HoldStep);
        if (await store.FindOperationAsync(key, ct) is { } recorded)
        {
            var replayed = Enum.Parse<HoldResult>(recorded);
            if (replayed == HoldResult.Held) await store.TransitionAsync(paymentId, PaymentStatus.FundsHeld, ct: ct);
            return BankStep<HoldResult>.Done(replayed, replayed: true);
        }
        if (answerLost) return BankStep<HoldResult>.Ask(new BankRequest(BankOperation.CancelHold, key));
        var payment = await RequireAsync(paymentId, ct);
        return BankStep<HoldResult>.Ask(new BankRequest(BankOperation.Hold, key, payment.Amount, payment.Currency));
    }

    /// <summary>Результат заморозки или её отмены. Если банк мог заморозить, а ответа нет, заморозка отменяется.</summary>
    /// <exception cref="BankUnavailableException">Банк не отменил заморозку.</exception>
    public async Task<BankStep<HoldResult>> ApplyHoldResultAsync(string paymentId, string operation, string status, CancellationToken ct)
    {
        var key = Key(paymentId, HoldStep);
        if (operation == BankOperation.CancelHold)
        {
            if (status != BankStatus.Fulfilled) throw new BankUnavailableException("банк не отменил заморозку");
            await store.RecordAsync(key, paymentId, HoldStep, nameof(HoldResult.Cancelled), null, ct);
            return BankStep<HoldResult>.Done(HoldResult.Cancelled);
        }
        switch (status)
        {
            case BankStatus.Fulfilled:
                await store.RecordAsync(key, paymentId, HoldStep, nameof(HoldResult.Held), PaymentStatus.FundsHeld, ct);
                return BankStep<HoldResult>.Done(HoldResult.Held);
            case BankStatus.Rejected:
                await store.RecordAsync(key, paymentId, HoldStep, nameof(HoldResult.Declined), null, ct);
                return BankStep<HoldResult>.Done(HoldResult.Declined);
            default:
                return BankStep<HoldResult>.Ask(new BankRequest(BankOperation.CancelHold, key));
        }
    }

    /// <summary>
    /// Списание замороженной суммы и перевод продавцу — точка невозврата. Перевод уходит в банк один раз:
    /// если он уже отправлялся, а итог не записан, итог узнаёт только уточнение статуса.
    /// </summary>
    /// <exception cref="PaymentNotApprovedException">Платёж не одобрен к переводу.</exception>
    /// <param name="window">Срок исполнения перевода банком, если он задан для этого платежа отдельно.</param>
    public async Task<BankStep<TransferOutcome>> BeginTransferAsync(string paymentId, TimeSpan? window, CancellationToken ct)
    {
        var key = Key(paymentId, TransferStep);
        if (await store.FindOperationAsync(key, ct) is { } recorded)
        {
            var done = Enum.Parse<TransferResult>(recorded) == TransferResult.Done;
            if (done) await store.TransitionAsync(paymentId, PaymentStatus.Completed, ct: ct);
            return BankStep<TransferOutcome>.Done(done ? TransferOutcome.Done : TransferOutcome.Declined, replayed: true);
        }
        var payment = await RequireAsync(paymentId, ct);
        if (payment.TransferDeadline is not null)
        {
            await store.TransitionAsync(paymentId, PaymentStatus.TransferStatusUnknown, ct: ct);
            return BankStep<TransferOutcome>.Done(TransferOutcome.Unknown, replayed: true);
        }

        var executeBefore = DateTimeOffset.UtcNow + (window ?? settings.TransferExecutionWindow);
        await store.TransitionAsync(paymentId, PaymentStatus.Approved, ct: ct); // после cut-off платёж уже CUT_OFF_APPROVED
        if (!await store.TransitionAsync(paymentId, PaymentStatus.Transferring, transferDeadline: executeBefore, ct: ct))
            throw new PaymentNotApprovedException(paymentId, (await RequireAsync(paymentId, ct)).Status);
        return BankStep<TransferOutcome>.Ask(
            new BankRequest(BankOperation.Transfer, key, payment.Amount, payment.Currency, payment.CounterpartyId, executeBefore));
    }

    /// <summary>
    /// Результат перевода. Шаг идёт по итогу из журнала: если там уже другой итог, банк с журналом расходится,
    /// и разморозку, на которую этот итог приведёт, банк отклонит — её разберёт дежурный.
    /// </summary>
    public async Task<TransferOutcome> ApplyTransferResultAsync(string paymentId, string status, CancellationToken ct)
    {
        var key = Key(paymentId, TransferStep);
        string recorded;
        switch (status)
        {
            case BankStatus.Fulfilled:
                recorded = await store.RecordAsync(key, paymentId, TransferStep, nameof(TransferResult.Done), PaymentStatus.Completed, ct);
                break;
            case BankStatus.Rejected:
                recorded = await store.RecordAsync(key, paymentId, TransferStep, nameof(TransferResult.Declined), null, ct);
                break;
            // «Срок истёк» — суждение шлюза, а не банка: «не выполнен» записывает только уточнение статуса после срока с запасом
            default:
                await store.TransitionAsync(paymentId, PaymentStatus.TransferStatusUnknown, ct: ct);
                return TransferOutcome.Unknown;
        }
        return recorded == nameof(TransferResult.Done) ? TransferOutcome.Done : TransferOutcome.Declined;
    }

    /// <summary>Уточнение статуса перевода: итог из журнала или запрос статуса в банк.</summary>
    public async Task<BankStep<TransferResult>> BeginTransferStatusAsync(string paymentId, CancellationToken ct)
    {
        var key = Key(paymentId, TransferStep);
        if (await store.FindOperationAsync(key, ct) is { } recorded)
        {
            var replayed = Enum.Parse<TransferResult>(recorded);
            if (replayed == TransferResult.Done) await store.TransitionAsync(paymentId, PaymentStatus.Completed, ct: ct);
            return BankStep<TransferResult>.Done(replayed, replayed: true);
        }
        return BankStep<TransferResult>.Ask(new BankRequest(BankOperation.TransferStatus, key));
    }

    /// <returns><c>null</c>, пока банк не нашёл перевод, а срок его исполнения с запасом ещё не истёк.</returns>
    /// <param name="askedAt">
    /// Когда банк спросили о переводе. «Не найден» окончателен, только если спросили уже после срока с запасом:
    /// ответ на более ранний запрос мог пролежать в Kafka, а перевод — пройти после него.
    /// </param>
    /// <param name="clockSkewMargin">Запас на расхождение часов, если он задан для этого платежа отдельно.</param>
    /// <exception cref="BankUnavailableException">Банк не ответил на запрос статуса.</exception>
    public async Task<TransferResult?> ApplyTransferStatusAsync(string paymentId, string status, DateTimeOffset askedAt,
        TimeSpan? clockSkewMargin, CancellationToken ct)
    {
        var key = Key(paymentId, TransferStep);
        TransferResult result;
        switch (status)
        {
            case BankStatus.Fulfilled: result = TransferResult.Done; break;
            case BankStatus.Rejected: result = TransferResult.Declined; break;
            case BankStatus.NotFound:
                var deadline = (await RequireAsync(paymentId, ct)).TransferDeadline;
                if (deadline is null || askedAt < deadline + (clockSkewMargin ?? settings.ClockSkewMargin)) return null;
                result = TransferResult.NotExecuted;
                break;
            default: throw new BankUnavailableException("банк не ответил на запрос статуса перевода");
        }
        // итог мог уже записать опоздавший результат перевода: верно то, что в журнале
        var recorded = Enum.Parse<TransferResult>(await store.RecordAsync(key, paymentId, TransferStep, result.ToString(),
            result == TransferResult.Done ? PaymentStatus.Completed : null, ct));
        if (recorded == TransferResult.Done) await store.TransitionAsync(paymentId, PaymentStatus.Completed, ct: ct);
        return recorded;
    }

    /// <summary>
    /// Компенсация заморозки. Если перевод уходил в банк и его итог не записан, шаг сначала запрашивает статус
    /// перевода: размораживать можно только после однозначного «отклонён» или «не выполнен».
    /// </summary>
    /// <exception cref="TransferCompletedException">Перевод выполнен.</exception>
    public async Task<BankStep<ReleaseResult>> BeginReleaseAsync(string paymentId, CancellationToken ct)
    {
        var payment = await RequireAsync(paymentId, ct);
        if (payment.TransferDeadline is not null)
        {
            var transfer = await store.FindOperationAsync(Key(paymentId, TransferStep), ct);
            if (transfer == nameof(TransferResult.Done)) throw new TransferCompletedException(paymentId);
            if (transfer is null)
                return BankStep<ReleaseResult>.Ask(new BankRequest(BankOperation.TransferStatus, Key(paymentId, TransferStep)));
        }

        var key = Key(paymentId, ReleaseStep);
        await store.TransitionAsync(paymentId, PaymentStatus.ReleasingFunds, ct: ct);
        if (await store.FindOperationAsync(key, ct) is not null) return BankStep<ReleaseResult>.Done(ReleaseResult.Released, replayed: true);
        return BankStep<ReleaseResult>.Ask(new BankRequest(BankOperation.Release, key));
    }

    /// <summary>Результат запроса статуса перевода перед разморозкой или самой разморозки.</summary>
    /// <exception cref="TransferMayHaveHappenedException">Итог перевода ещё не известен.</exception>
    /// <exception cref="TransferCompletedException">Перевод выполнен.</exception>
    /// <exception cref="ReleaseRefusedException">Банк отказал: сумма уже списана переводом.</exception>
    /// <exception cref="BankUnavailableException">Банк не ответил, деньги остаются замороженными.</exception>
    public async Task<BankStep<ReleaseResult>> ApplyReleaseResultAsync(string paymentId, string operation, string status,
        DateTimeOffset askedAt, TimeSpan? clockSkewMargin, CancellationToken ct)
    {
        if (operation == BankOperation.TransferStatus)
        {
            switch (await ApplyTransferStatusAsync(paymentId, status, askedAt, clockSkewMargin, ct))
            {
                case null: throw new TransferMayHaveHappenedException(paymentId);
                case TransferResult.Done: throw new TransferCompletedException(paymentId);
                default: return await BeginReleaseAsync(paymentId, ct);
            }
        }
        if (status == BankStatus.Rejected)
            throw new ReleaseRefusedException(paymentId, await store.FindOperationAsync(Key(paymentId, TransferStep), ct));
        if (status != BankStatus.Fulfilled) throw new BankUnavailableException("банк не отвечает на разморозку");
        await store.RecordAsync(Key(paymentId, ReleaseStep), paymentId, ReleaseStep, "Released", null, ct);
        return BankStep<ReleaseResult>.Done(ReleaseResult.Released);
    }

    public Task RejectAsync(string paymentId, string? reason, CancellationToken ct) =>
        store.TransitionAsync(paymentId, PaymentStatus.Rejected, rejectReason: reason, ct: ct);

    private async Task<Payment> RequireAsync(string paymentId, CancellationToken ct) =>
        await store.GetAsync(paymentId, ct) ?? throw new InvalidOperationException($"платёж {paymentId} не найден");
}
