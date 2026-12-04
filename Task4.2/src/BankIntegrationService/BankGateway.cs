using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Messaging;
using static Messaging.BankOperation;

namespace BankIntegrationService;

/// <summary>
/// Исполняет команды и запросы к банку через его REST API и публикует результат. Состояния не хранит:
/// повтор команды безопасен, банк выполняет операцию с одним ключом один раз.
/// </summary>
public sealed class BankGateway(HttpClient bank, IMessagePublisher publisher, ILogger<BankGateway> log)
{
    private sealed record OperationAnswer(string Result);

    private sealed record StatusAnswer(string Status);

    private sealed record DebitAnswer(decimal Debited);

    private sealed record Outcome(string Status, decimal? Amount = null, string? Detail = null);

    /// <summary>Банк ответил не по контракту: для шлюза это то же, что нет ответа.</summary>
    private sealed class NoAnswerException(string message) : Exception(message);

    /// <summary>Банк отказал в операции (HTTP 409): повтор этого не изменит.</summary>
    private sealed class RefusedException(string message) : Exception(message);

    /// <exception cref="UnreadableMessageException">Команда не по контракту.</exception>
    public async Task HandleAsync(string topic, string key, string value, CancellationToken ct)
    {
        var command = MessageJson.Read<BankCommand>(value);
        var askedAt = DateTimeOffset.UtcNow;
        var outcome = command.ExecuteBefore < askedAt
            ? await AfterDeadlineAsync(command, ct)
            : await CallAsync(command, ct);
        await publisher.PublishAsync(Topics.BankOperationResult, command.PaymentId,
            new BankOperationResult(command.CorrelationId, command.Operation, command.PaymentId, command.IdempotencyKey,
                outcome.Status, askedAt, outcome.Amount, outcome.Detail), ct);

        var level = command.Operation == Release && outcome.Status == BankStatus.Rejected ? LogLevel.Error
            : outcome.Status is BankStatus.Unknown or BankStatus.Failed or BankStatus.Expired ? LogLevel.Warning : LogLevel.Information;
        log.Log(level, "{PaymentId} {Operation} {Key}: {Status}{Detail}", command.PaymentId, command.Operation, command.IdempotencyKey,
            outcome.Status, outcome.Detail is null ? "" : $" ({outcome.Detail})");
    }

    /// <summary>
    /// Срок исполнения истёк. Это может быть повтор команды, которую банк уже выполнил, а шлюз упал до публикации
    /// результата: тогда банк знает операцию по ключу, и возвращается его итог. Иначе операция в банк не отправляется.
    /// </summary>
    private async Task<Outcome> AfterDeadlineAsync(BankCommand c, CancellationToken ct)
    {
        var statusQuery = c.Operation switch { Transfer => TransferStatus, Refund => RefundStatus, _ => null };
        if (statusQuery is null) return new Outcome(BankStatus.Expired, Detail: "срок исполнения истёк, в банк не отправлено");
        var known = await CallAsync(c with { Operation = statusQuery }, ct);
        return known.Status switch
        {
            BankStatus.Fulfilled => known with { Detail = "срок исполнения истёк, банк уже провёл операцию по этому ключу" },
            BankStatus.Rejected => known with { Detail = "срок исполнения истёк, банк уже отклонил операцию по этому ключу" },
            BankStatus.NotFound => new Outcome(BankStatus.Expired, Detail: "срок исполнения истёк, банк операцию не знает, в банк не отправлено"),
            _ => new Outcome(BankStatus.Unknown, Detail: "срок исполнения истёк, итог в банке узнать не удалось"),
        };
    }

    private async Task<Outcome> CallAsync(BankCommand c, CancellationToken ct)
    {
        try
        {
            switch (c.Operation)
            {
                case Hold:
                    var held = await PostAsync<OperationAnswer>("holds",
                        new { key = c.IdempotencyKey, paymentId = c.PaymentId, amount = c.Amount, currency = c.Currency, emulate = c.Emulate }, ct);
                    return Operation(held.Result, "HELD");
                case CancelHold:
                    await SendAsync(HttpMethod.Post, $"holds/{Path(c.IdempotencyKey)}/cancel", null, ct);
                    return new Outcome(BankStatus.Fulfilled);
                case Transfer:
                    var transferred = await PostAsync<OperationAnswer>("transfers",
                        new { key = c.IdempotencyKey, paymentId = c.PaymentId, counterpartyId = c.CounterpartyId, executeBefore = c.ExecuteBefore, emulate = c.Emulate }, ct);
                    return Operation(transferred.Result, "DONE");
                case Refund:
                    var refunded = await PostAsync<OperationAnswer>("refunds",
                        new { key = c.IdempotencyKey, paymentId = c.PaymentId, amount = c.Amount, executeBefore = c.ExecuteBefore, emulate = c.Emulate }, ct);
                    return Operation(refunded.Result, "DONE");
                case TransferStatus:
                    return Status(await GetAsync<StatusAnswer>($"transfers/{Path(c.IdempotencyKey)}", ct));
                case RefundStatus:
                    return Status(await GetAsync<StatusAnswer>($"refunds/{Path(c.IdempotencyKey)}", ct));
                case Release:
                    try
                    {
                        using var released = await SendAsync(HttpMethod.Post, "releases", new { key = c.IdempotencyKey, paymentId = c.PaymentId, emulate = c.Emulate }, ct);
                    }
                    catch (RefusedException)
                    {
                        // разморозку банк отклоняет, только если сумма уже списана переводом: это не «банк не отвечает»
                        return new Outcome(BankStatus.Rejected, Detail: "банк отказал в разморозке: сумма уже списана переводом продавцу");
                    }
                    return new Outcome(BankStatus.Fulfilled);
                case DebitCounterparty:
                    var debit = await PostAsync<DebitAnswer>("debits",
                        new { key = c.IdempotencyKey, paymentId = c.PaymentId, counterpartyId = c.CounterpartyId, amount = c.Amount, emulate = c.Emulate }, ct);
                    return new Outcome(BankStatus.Fulfilled, debit.Debited);
                default:
                    throw new UnreadableMessageException($"неизвестная операция {c.Operation}");
            }
        }
        catch (Exception e) when (e is HttpRequestException or NoAnswerException or RefusedException or JsonException
                                      || (e is TaskCanceledException && !ct.IsCancellationRequested))
        {
            // заморозка, перевод и возврат могли пройти; остальное банк точно не выполнил или ничего не меняет
            var status = c.Operation is Hold or Transfer or Refund ? BankStatus.Unknown : BankStatus.Failed;
            return new Outcome(status, Detail: e switch
            {
                TaskCanceledException => "банк не ответил вовремя",
                HttpRequestException => "соединение с банком оборвано",
                _ => $"ответ банка не по контракту: {e.Message}",
            });
        }
    }

    private static Outcome Operation(string result, string success) => result switch
    {
        _ when result == success => new Outcome(BankStatus.Fulfilled),
        "DECLINED" => new Outcome(BankStatus.Rejected),
        _ => throw new NoAnswerException($"неожиданный ответ {result}"),
    };

    private static Outcome Status(StatusAnswer answer) => answer.Status switch
    {
        "DONE" => new Outcome(BankStatus.Fulfilled),
        "DECLINED" => new Outcome(BankStatus.Rejected),
        "NOT_FOUND" => new Outcome(BankStatus.NotFound),
        _ => throw new NoAnswerException($"неожиданный статус {answer.Status}"),
    };

    private async Task<T> PostAsync<T>(string path, object body, CancellationToken ct)
    {
        using var response = await SendAsync(HttpMethod.Post, path, body, ct);
        return await response.Content.ReadFromJsonAsync<T>(MessageJson.Options, ct) ?? throw new NoAnswerException("пустой ответ");
    }

    private async Task<T> GetAsync<T>(string path, CancellationToken ct)
    {
        using var response = await SendAsync(HttpMethod.Get, path, null, ct);
        return await response.Content.ReadFromJsonAsync<T>(MessageJson.Options, ct) ?? throw new NoAnswerException("пустой ответ");
    }

    private async Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, object? body, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(method, path);
        if (body is not null) request.Content = JsonContent.Create(body, options: MessageJson.Options);
        var response = await bank.SendAsync(request, ct);
        if (response.IsSuccessStatusCode) return response;
        var code = response.StatusCode;
        response.Dispose();
        if (code == HttpStatusCode.Conflict) throw new RefusedException($"HTTP {(int)code}");
        throw new NoAnswerException($"HTTP {(int)code}");
    }

    // ключ вида paymentId:STEP — без кодирования двоеточие в относительном пути читается как схема URI
    private static string Path(string key) => Uri.EscapeDataString(key);
}
