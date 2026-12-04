namespace PaymentService.Payments;

public enum HoldResult { Held, Declined, Cancelled }

public enum TransferResult { Done, Declined, NotExecuted }

/// <summary>Запрос сервису интеграции с банком. Ключ идемпотентности — paymentId:STEP.</summary>
/// <param name="Operation">Операция из <see cref="Messaging.BankOperation"/>.</param>
/// <param name="ExecuteBefore">После этого момента банк операцию не исполняет.</param>
public sealed record BankRequest(
    string Operation, string IdempotencyKey, decimal? Amount = null, string? Currency = null, string? CounterpartyId = null,
    DateTimeOffset? ExecuteBefore = null);

/// <summary>Что шагу делать дальше: итог уже известен или нужно отправить запрос в банк и дождаться результата.</summary>
/// <param name="Replayed">Итог взят из журнала операций: шаг выполняется повторно.</param>
public sealed record BankStep<T>(T? Outcome, BankRequest? Request, bool Replayed = false) where T : struct
{
    public static BankStep<T> Done(T outcome, bool replayed = false) => new(outcome, null, replayed);

    public static BankStep<T> Ask(BankRequest request) => new(null, request);
}

public sealed class BankUnavailableException(string message) : Exception(message);
