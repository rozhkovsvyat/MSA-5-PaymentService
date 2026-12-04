using System.Reflection;
using Messaging;
using PaymentService.Payments;

namespace PaymentService.Process;

using Continuation = Func<JobContext, BankOperationResult, CancellationToken, Task<StepResult>>;

/// <summary>
/// Результаты операций банка из Kafka. Результат находит команду, которая его ждала, продолжает её шаг
/// и сообщает Zeebe итог задачи.
/// </summary>
public sealed class BankResults(PendingBankCommands pending, PaymentSteps paymentSteps, RefundSteps refundSteps,
    PaymentOperations payments, RefundOperations refunds, JobFinisher finisher, StandInScenarios scenarios, ILogger<BankResults> log)
{
    private readonly Dictionary<string, Continuation> continuations = new object[] { paymentSteps, refundSteps }
        .SelectMany(steps => steps.GetType().GetMethods()
            .Select(m => (m.GetCustomAttribute<BankResultAttribute>()?.JobType, Method: m))
            .Where(x => x.JobType is not null)
            .Select(x => (x.JobType!, x.Method.CreateDelegate<Continuation>(steps))))
        .ToDictionary(x => x.Item1, x => x.Item2);

    /// <summary>Типы задач, которые ждут результат операции банка.</summary>
    public static IReadOnlySet<string> JobTypes { get; } = new[] { typeof(PaymentSteps), typeof(RefundSteps) }
        .SelectMany(t => t.GetMethods()).Select(m => m.GetCustomAttribute<BankResultAttribute>()?.JobType).OfType<string>().ToHashSet();

    /// <exception cref="UnreadableMessageException">Результат не совпадает с командой, которая его ждёт, или платежа нет.</exception>
    public async Task HandleAsync(BankOperationResult result, CancellationToken ct)
    {
        if (!BankOperation.IsKnown(result.Operation) || !BankStatus.IsKnown(result.Status))
            throw new UnreadableMessageException($"результат {result.Operation} со статусом {result.Status}");
        // результат с чужим платежом, операцией или ключом не должен завершить задачу этой команды
        if (await pending.FindAsync(result.CorrelationId, ct) is { } expected
            && (expected.PaymentId != result.PaymentId || expected.Operation != result.Operation || expected.IdempotencyKey != result.IdempotencyKey))
            throw new UnreadableMessageException(
                $"результат {result.Operation} {result.IdempotencyKey} не совпадает с командой {expected.Operation} {expected.IdempotencyKey}");
        var command = await pending.TakeAsync(result.CorrelationId, ct);
        if (command is null)
        {
            await RecordLateAsync(result, ct);
            return;
        }
        var job = new JobContext(command.JobType, command.JobKey, 0, command.Retries, command.Variables, command.Headers);
        scenarios.Remember(job.PaymentId, job.Get<StandInScenario>("emulate") ?? new StandInScenario());
        StepResult next;
        try
        {
            next = await continuations[command.JobType](job, result, ct);
        }
        catch (MessageNotPublishedException e)
        {
            next = new StepResult.RetryLater(e.Message, JobWorkers.BrokerOutagePause);
        }
        catch (Exception e)
        {
            next = new StepResult.Retry(e.Message);
        }
        await finisher.FinishAsync(job, next, ct);
    }

    /// <summary>
    /// Задача этот результат уже не ждёт. Итог перевода и возврата — выполнен, отклонён, срок истёк — всё равно
    /// записывается в журнал. «Неизвестно» и «банк недоступен» итога не несут: шаг уже уточняет статус сам.
    /// </summary>
    /// <exception cref="UnreadableMessageException">Платежа нет или ключ операции не его: повтор это не исправит.</exception>
    private async Task RecordLateAsync(BankOperationResult result, CancellationToken ct)
    {
        if (await payments.GetAsync(result.PaymentId, ct) is null)
            throw new UnreadableMessageException($"результат {result.Operation} по неизвестному платежу {result.PaymentId}");
        if (result.Status is not (BankStatus.Fulfilled or BankStatus.Rejected or BankStatus.Expired))
        {
            log.LogInformation("{PaymentId} результат {Operation} {Key} ({Status}) пришёл, когда шаг его уже не ждал: итога в нём нет, шаг уточняет статус сам",
                result.PaymentId, result.Operation, result.IdempotencyKey, result.Status);
            return;
        }
        switch (result.Operation)
        {
            case BankOperation.Transfer when result.Status != BankStatus.Expired:
                // ключ перевода у платежа один: результат с другим ключом не о нём
                if (result.IdempotencyKey != PaymentOperations.Key(result.PaymentId, PaymentOperations.TransferStep))
                    throw new UnreadableMessageException($"результат перевода с чужим ключом {result.IdempotencyKey}");
                var recorded = await payments.ApplyTransferResultAsync(result.PaymentId, result.Status, ct);
                if (result.Status == BankStatus.Fulfilled && recorded != TransferOutcome.Done)
                {
                    log.LogError("{PaymentId} результат перевода пришёл, когда шаг его уже не ждал: банк перевёл деньги, а в журнале перевод не выполнен — журнал расходится с банком, нужна сверка",
                        result.PaymentId);
                    return;
                }
                break;
            case BankOperation.Refund when result.Status != BankStatus.Expired:
                if (!int.TryParse(result.IdempotencyKey.Split(':')[^1], out var attempt)
                    || result.IdempotencyKey != RefundOperations.RefundKey(result.PaymentId, attempt))
                    throw new UnreadableMessageException($"результат возврата с чужим ключом {result.IdempotencyKey}");
                await refunds.ApplyRefundResultAsync(result.PaymentId, attempt, result.Status, ct);
                break;
            default:
                return;
        }
        log.LogInformation("{PaymentId} результат {Operation} пришёл, когда шаг его уже не ждал: {Status} записан в журнал",
            result.PaymentId, result.Operation, result.Status);
    }
}
