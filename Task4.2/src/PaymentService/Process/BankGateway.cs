using Messaging;
using PaymentService.Payments;

namespace PaymentService.Process;

/// <summary>
/// Отправляет команды сервису интеграции с банком. Обработчик после отправки задачу не завершает: её завершит
/// результат команды. Если результат не пришёл за срок активации задачи, Zeebe выдаст её заново.
/// </summary>
public sealed class BankGateway(IMessagePublisher bus, PendingBankCommands pending, StandInScenarios scenarios)
{
    /// <returns><c>true</c>, если эту задачу уже выдавали и ответ на её команду не пришёл.</returns>
    public Task<bool> AnswerLostAsync(JobContext job, CancellationToken ct) => pending.DropForJobAsync(job.Key, ct);

    /// <summary>
    /// Банк ответил, но операцию не подтвердил: при повторной выдаче задачи шаг должен считать ответ потерянным,
    /// как если бы команда осталась без результата.
    /// </summary>
    public Task KeepAnswerLostAsync(JobContext job, CancellationToken ct) =>
        pending.AddAsync(new PendingBankCommand(Guid.NewGuid().ToString(), job.PaymentId, null, null, job.Step, job.Key, job.Retries,
            job.VariablesJson, job.HeadersJson), ct);

    public async Task<StepResult> AskAsync(JobContext job, BankRequest request, CancellationToken ct)
    {
        var correlationId = Guid.NewGuid().ToString();
        await pending.AddAsync(new PendingBankCommand(correlationId, job.PaymentId, request.Operation, request.IdempotencyKey, job.Step, job.Key,
            job.Retries, job.VariablesJson, job.HeadersJson), ct);
        try
        {
            await bus.PublishAsync(Topics.BankCommand, job.PaymentId,
                new BankCommand(correlationId, request.Operation, job.PaymentId, request.IdempotencyKey, request.Amount, request.Currency,
                    request.CounterpartyId, request.ExecuteBefore, scenarios.For(job.PaymentId).Bank()), ct);
        }
        catch
        {
            await pending.RemoveAsync(correlationId, CancellationToken.None);
            throw;
        }
        return new StepResult.Deferred();
    }
}
