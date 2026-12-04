using Bank;
using Messaging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PaymentService.Payments;

namespace PaymentService.Tests;

/// <summary>
/// Денежные операции на настоящей PostgreSQL и заглушке банка. Запрос шага проводится через банк так же,
/// как это делает сервис интеграции, и его результат применяется к операции.
/// </summary>
internal sealed class TestStand(NpgsqlDataSource db, Emulation emulate, PaymentSettings settings)
{
    private readonly BankStandIn bank = new(NullLogger<BankStandIn>.Instance);

    public PaymentStore Store { get; } = new(db);

    public PaymentOperations Payments { get; } = new(new PaymentStore(db), settings);

    public RefundOperations Refunds { get; } = new(new PaymentStore(db), new RefundStore(db), settings);

    /// <summary>Сколько раз операция уходила в банк.</summary>
    public Dictionary<string, int> Sent { get; } = [];

    public async Task<string> NewPaymentAsync(CancellationToken ct)
    {
        var id = Guid.NewGuid().ToString();
        await Payments.CreateAsync(new NewPayment(id, "client-1", "seller-1", 1500m, "RUB", DateTimeOffset.UtcNow), ct);
        return id;
    }

    public async Task<(HoldResult Result, bool Replayed)> HoldAsync(string id, CancellationToken ct, bool answerLost = false)
    {
        var step = await Payments.BeginHoldAsync(id, answerLost, ct);
        while (step.Request is { } request)
            step = await Payments.ApplyHoldResultAsync(id, request.Operation, Execute(id, request).Status, ct);
        return (step.Outcome!.Value, step.Replayed);
    }

    public async Task<(TransferOutcome Outcome, bool Replayed)> TransferAsync(string id, CancellationToken ct)
    {
        var step = await Payments.BeginTransferAsync(id, null, ct);
        if (step.Request is not { } request) return (step.Outcome!.Value, step.Replayed);
        return (await Payments.ApplyTransferResultAsync(id, Execute(id, request).Status, ct), false);
    }

    public async Task<TransferResult?> TransferStatusAsync(string id, CancellationToken ct)
    {
        var step = await Payments.BeginTransferStatusAsync(id, ct);
        if (step.Request is not { } request) return step.Outcome;
        var askedAt = DateTimeOffset.UtcNow;
        return await Payments.ApplyTransferStatusAsync(id, Execute(id, request).Status, askedAt, null, ct);
    }

    /// <returns><c>true</c>, если разморозка уже была выполнена раньше.</returns>
    public async Task<bool> ReleaseAsync(string id, CancellationToken ct)
    {
        var step = await Payments.BeginReleaseAsync(id, ct);
        while (step.Request is { } request)
        {
            var askedAt = DateTimeOffset.UtcNow;
            step = await Payments.ApplyReleaseResultAsync(id, request.Operation, Execute(id, request).Status, askedAt, null, ct);
        }
        return step.Replayed;
    }

    public async Task CompleteAsync(string id, CancellationToken ct)
    {
        await HoldAsync(id, ct);
        await Payments.MarkChecksStartedAsync(id, ct);
        await TransferAsync(id, ct);
    }

    public async Task<(RefundOutcome Outcome, bool Replayed)> RefundAsync(string id, int attempt, CancellationToken ct)
    {
        var step = await Refunds.BeginRefundAsync(id, attempt, null, ct);
        if (step.Request is not { } request) return (step.Outcome!.Value, step.Replayed);
        return (await Refunds.ApplyRefundResultAsync(id, attempt, Execute(id, request).Status, ct), false);
    }

    public async Task<RefundResult?> RefundStatusAsync(string id, int attempt, CancellationToken ct)
    {
        var step = await Refunds.BeginRefundStatusAsync(id, attempt, ct);
        if (step.Request is not { } request) return step.Outcome;
        var askedAt = DateTimeOffset.UtcNow;
        return await Refunds.ApplyRefundStatusAsync(id, attempt, Execute(id, request).Status, askedAt, null, ct);
    }

    public async Task<(RecoveryResult Result, bool Replayed)> RecoverAsync(string id, CancellationToken ct)
    {
        var step = await Refunds.BeginRecoverAsync(id, ct);
        if (step.Request is not { } request) return (step.Outcome!.Value, step.Replayed);
        var (status, amount) = Execute(id, request);
        return (await Refunds.ApplyRecoverResultAsync(id, status, amount, ct), false);
    }

    /// <summary>Проводит запрос через заглушку банка и переводит её ответ в статус результата, как сервис интеграции.</summary>
    public (string Status, decimal? Amount) Execute(string paymentId, BankRequest request)
    {
        Sent[request.Operation] = Sent.GetValueOrDefault(request.Operation) + 1;
        if (request.ExecuteBefore is { } deadline && DateTimeOffset.UtcNow >= deadline)
        {
            // как шлюз: повтор уже выполненной операции получает итог банка, новая операция в банк не уходит
            var status = request.Operation switch
            {
                BankOperation.Transfer => State(bank.TransferStatus(request.IdempotencyKey).Status),
                BankOperation.Refund => State(bank.RefundStatus(request.IdempotencyKey).Status),
                _ => BankStatus.NotFound,
            };
            return (status == BankStatus.NotFound ? BankStatus.Expired : status, null);
        }
        switch (request.Operation)
        {
            case BankOperation.Hold:
                return (Outcome(bank.Hold(new HoldRequest(request.IdempotencyKey, paymentId, request.Amount ?? 0, request.Currency, emulate))?.Result, "HELD"), null);
            case BankOperation.CancelHold:
                bank.CancelHold(request.IdempotencyKey);
                return (BankStatus.Fulfilled, null);
            case BankOperation.Transfer:
                return (Outcome(bank.Transfer(new TransferRequest(request.IdempotencyKey, paymentId, request.CounterpartyId, request.ExecuteBefore, emulate))?.Result, "DONE"), null);
            case BankOperation.TransferStatus:
                return (State(bank.TransferStatus(request.IdempotencyKey).Status), null);
            case BankOperation.Release:
                return (bank.Release(new ReleaseRequest(request.IdempotencyKey, paymentId, emulate)) switch
                {
                    ReleaseOutcome.Released => BankStatus.Fulfilled,
                    ReleaseOutcome.AlreadyTransferred => BankStatus.Rejected, // HTTP 409: сумма уже списана переводом
                    _ => BankStatus.Failed,
                }, null);
            case BankOperation.Refund:
                return (Outcome(bank.Refund(new RefundRequest(request.IdempotencyKey, paymentId, request.Amount ?? 0, request.ExecuteBefore, emulate))?.Result, "DONE"), null);
            case BankOperation.RefundStatus:
                return (State(bank.RefundStatus(request.IdempotencyKey).Status), null);
            case BankOperation.DebitCounterparty:
                return (BankStatus.Fulfilled, bank.Debit(new DebitRequest(request.IdempotencyKey, paymentId, request.CounterpartyId!, request.Amount ?? 0, emulate)).Debited);
            default:
                throw new ArgumentOutOfRangeException(nameof(request), request.Operation, "неизвестная операция банка");
        }
    }

    // нет ответа — банк мог выполнить операцию
    private static string Outcome(string? answer, string success) =>
        answer is null ? BankStatus.Unknown : answer == success ? BankStatus.Fulfilled : BankStatus.Rejected;

    private static string State(string status) => status switch
    {
        "DONE" => BankStatus.Fulfilled,
        "DECLINED" => BankStatus.Rejected,
        _ => BankStatus.NotFound,
    };
}
