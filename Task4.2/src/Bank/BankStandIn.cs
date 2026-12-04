using System.Text.Json;

namespace Bank;

/// <param name="Hold">OK | DECLINE | LOST (заморожено, ответ потерян) | LATE (запрос дошёл до банка уже после отмены).</param>
/// <param name="Transfer">
/// OK | DECLINE | LOST (переведено, ответ потерян) | NOT_RECEIVED (запрос не дошёл до банка) |
/// SLOW_ANSWER (переведено сразу, ответ уходит через <see cref="BankStandIn.SlowAnswerDelay"/>).
/// </param>
/// <param name="ReleaseFailures">Сколько раз подряд банк не ответит на разморозку.</param>
/// <param name="Refund">OK | DECLINE (по старым реквизитам) | LOST.</param>
/// <param name="RefundNotReceived">Сколько отправок возврата подряд не дойдёт до банка.</param>
/// <param name="SellerBalance">Баланс продавца для удержания возврата.</param>
public sealed record Emulation(
    string Hold = "OK", string Transfer = "OK", int ReleaseFailures = 0, string Refund = "OK", int RefundNotReceived = 0,
    decimal SellerBalance = 1_000_000m);

public sealed record HoldRequest(string Key, string PaymentId, decimal Amount, string? Currency, Emulation? Emulate = null);

public sealed record TransferRequest(string Key, string PaymentId, string? CounterpartyId, DateTimeOffset? ExecuteBefore = null, Emulation? Emulate = null);

public sealed record ReleaseRequest(string Key, string PaymentId, Emulation? Emulate = null);

public sealed record RefundRequest(string Key, string PaymentId, decimal Amount, DateTimeOffset? ExecuteBefore = null, Emulation? Emulate = null);

public sealed record DebitRequest(string Key, string PaymentId, string CounterpartyId, decimal Amount, Emulation? Emulate = null);

public sealed record OperationAnswer(string Result);

public sealed record StatusAnswer(string Status);

public sealed record DebitAnswer(decimal Debited);

public enum ReleaseOutcome { Released, NoAnswer, AlreadyTransferred }

/// <summary>
/// Состояние банка-заглушки: операции идемпотентны по ключу, отменённый ключ заморозки больше не принимается,
/// перевод списывает замороженную сумму, и разморозить её после перевода нельзя.
/// Если задан файл состояния, каждая операция записывается в него до ответа клиенту, а при запуске состояние
/// читается из него: перезапуск банка не стирает историю операций.
/// Методы возвращают null, если ответ до клиента не доходит.
/// </summary>
public sealed class BankStandIn
{
    private const string Held = "HELD", Declined = "DECLINED", Done = "DONE", NotFound = "NOT_FOUND";

    // через сколько «опоздавший» запрос заморозки доходит до банка в сценарии LATE
    private static readonly TimeSpan LateHoldDelay = TimeSpan.FromSeconds(1);

    /// <summary>Через сколько банк отвечает на перевод в сценарии SLOW_ANSWER: меньше тайм-аута шлюза (5 с).</summary>
    public static readonly TimeSpan SlowAnswerDelay = TimeSpan.FromSeconds(4);

    // Столько выполненная операция не видна в запросе статуса. Это меньше запаса на расхождение часов, поэтому
    // «не найден» после срока исполнения и запаса значит «не выполнен» и у заглушки.
    private static readonly TimeSpan StatusLag = TimeSpan.FromSeconds(1);

    private sealed class State
    {
        public Dictionary<string, string> Holds { get; set; } = []; // ключ → paymentId
        public HashSet<string> VoidedHolds { get; set; } = [];
        public Dictionary<string, string> Transfers { get; set; } = [];
        public Dictionary<string, string> Refunds { get; set; } = [];
        public Dictionary<string, decimal> Debits { get; set; } = [];
        public Dictionary<string, decimal> Balances { get; set; } = [];
        public Dictionary<string, DateTimeOffset> ExecutedAt { get; set; } = []; // ключ перевода или возврата → когда выполнен
        // поведение заглушки, заданное emulate
        public Dictionary<string, int> StatusQueries { get; set; } = [];
        public Dictionary<string, int> ReleaseAttempts { get; set; } = [];
        public HashSet<string> RefundDeclined { get; set; } = [];
        public Dictionary<string, int> RefundSends { get; set; } = [];
    }

    private readonly ILogger<BankStandIn> log;
    private readonly string? stateFile;
    private readonly State state;
    private readonly Lock gate = new();

    /// <param name="stateFile">Файл состояния; без него банк хранит операции только в памяти.</param>
    public BankStandIn(ILogger<BankStandIn> log, string? stateFile = null)
    {
        this.log = log;
        this.stateFile = stateFile;
        state = stateFile is not null && File.Exists(stateFile)
            ? JsonSerializer.Deserialize<State>(File.ReadAllText(stateFile)) ?? new State()
            : new State();
        if (stateFile is not null)
            log.LogInformation("банк: состояние в {File}: заморозок {Holds}, переводов {Transfers}, возвратов {Refunds}",
                stateFile, state.Holds.Count, state.Transfers.Count, state.Refunds.Count);
    }

    public OperationAnswer? Hold(HoldRequest request)
    {
        var mode = (request.Emulate ?? new Emulation()).Hold;
        if (mode == "LATE")
        {
            _ = Task.Delay(LateHoldDelay).ContinueWith(_ => { lock (gate) HoldArrived(request); }, TaskScheduler.Default);
            log.LogWarning("{PaymentId} банк: запрос заморозки {Key} задержался в сети, ответа нет", request.PaymentId, request.Key);
            return null;
        }
        string result;
        lock (gate) result = mode == "DECLINE" ? Declined : HoldArrived(request);
        if (mode == "LOST" && result == Held)
        {
            log.LogWarning("{PaymentId} банк: заморозка {Key} {Amount} {Currency} проведена, ответ потерян",
                request.PaymentId, request.Key, request.Amount, request.Currency);
            return null;
        }
        log.LogInformation("{PaymentId} банк: заморозка {Key} {Amount} {Currency} — {Result}",
            request.PaymentId, request.Key, request.Amount, request.Currency, result);
        return new OperationAnswer(result);
    }

    /// <summary>Безопасно, даже если заморозки не было; повторная заморозка с этим ключом будет отклонена.</summary>
    public void CancelHold(string key)
    {
        bool released;
        lock (gate)
        {
            state.VoidedHolds.Add(key);
            released = state.Holds.Remove(key);
            Save();
        }
        log.LogInformation("{PaymentId} банк: заморозка {Key} отменена{Note}", PaymentOf(key), key, released ? "" : " (заморозки не было)");
    }

    public OperationAnswer? Transfer(TransferRequest request)
    {
        var mode = (request.Emulate ?? new Emulation()).Transfer;
        if (mode == "NOT_RECEIVED")
        {
            log.LogWarning("{PaymentId} банк: запрос перевода {Key} не дошёл до банка", request.PaymentId, request.Key);
            return null;
        }
        string? result;
        lock (gate)
        {
            result = Execute(state.Transfers, request.Key, request.ExecuteBefore, () => mode == "DECLINE" ? Declined : Done);
            // перевод списывает замороженную сумму: заморозки по платежу больше нет
            if (result == Done && HoldsOf(request.PaymentId).Count > 0)
            {
                foreach (var hold in HoldsOf(request.PaymentId)) state.Holds.Remove(hold);
                Save();
            }
        }
        if (result is null)
        {
            log.LogWarning("{PaymentId} банк: перевод {Key} не проведён — срок исполнения истёк", request.PaymentId, request.Key);
            return new OperationAnswer(Declined);
        }
        if (mode == "LOST")
        {
            log.LogWarning("{PaymentId} банк: перевод {Key} продавцу {CounterpartyId} — {Result}, ответ потерян",
                request.PaymentId, request.Key, request.CounterpartyId, result);
            return null;
        }
        if (mode == "SLOW_ANSWER")
        {
            log.LogWarning("{PaymentId} банк: перевод {Key} продавцу {CounterpartyId} — {Result}, ответ уйдёт через {Delay} с",
                request.PaymentId, request.Key, request.CounterpartyId, result, SlowAnswerDelay.TotalSeconds);
            return new OperationAnswer(result);
        }
        log.LogInformation("{PaymentId} банк: перевод {Key} продавцу {CounterpartyId} — {Result}",
            request.PaymentId, request.Key, request.CounterpartyId, result);
        return new OperationAnswer(result);
    }

    public StatusAnswer TransferStatus(string key) => Status("перевод", key, state.Transfers);

    public ReleaseOutcome Release(ReleaseRequest request)
    {
        lock (gate)
        {
            var attempt = state.ReleaseAttempts[request.Key] = state.ReleaseAttempts.GetValueOrDefault(request.Key) + 1;
            if (attempt <= (request.Emulate ?? new Emulation()).ReleaseFailures)
            {
                Save();
                log.LogWarning("{PaymentId} банк: не отвечает на разморозку {Key}", request.PaymentId, request.Key);
                return ReleaseOutcome.NoAnswer;
            }
            if (HoldsOf(request.PaymentId).Count == 0 && TransferredOf(request.PaymentId))
            {
                log.LogError("{PaymentId} банк: разморозка {Key} отклонена — сумма уже списана переводом продавцу", request.PaymentId, request.Key);
                return ReleaseOutcome.AlreadyTransferred;
            }
            foreach (var hold in HoldsOf(request.PaymentId)) state.Holds.Remove(hold);
            Save();
        }
        log.LogInformation("{PaymentId} банк: средства разморожены ({Key})", request.PaymentId, request.Key);
        return ReleaseOutcome.Released;
    }

    // под gate
    private List<string> HoldsOf(string paymentId) => state.Holds.Where(h => h.Value == paymentId).Select(h => h.Key).ToList();

    // под gate
    private bool TransferredOf(string paymentId) =>
        state.Transfers.Any(t => t.Value == Done && PaymentOf(t.Key) == paymentId);

    public OperationAnswer? Refund(RefundRequest request)
    {
        var emulate = request.Emulate ?? new Emulation();
        string? result;
        lock (gate)
        {
            var send = state.RefundSends[request.Key] = state.RefundSends.GetValueOrDefault(request.Key) + 1;
            if (send <= emulate.RefundNotReceived)
            {
                Save();
                log.LogWarning("{PaymentId} банк: запрос возврата {Key} не дошёл до банка", request.PaymentId, request.Key);
                return null;
            }
            // DECLINE: по старым реквизитам банк отказывает один раз, по новым — возвращает
            result = Execute(state.Refunds, request.Key, request.ExecuteBefore,
                () => emulate.Refund == "DECLINE" && state.RefundDeclined.Add(request.PaymentId) ? Declined : Done);
        }
        if (result is null)
        {
            log.LogWarning("{PaymentId} банк: возврат {Key} не проведён — срок исполнения истёк", request.PaymentId, request.Key);
            return new OperationAnswer(Declined);
        }
        if (emulate.Refund == "LOST")
        {
            log.LogWarning("{PaymentId} банк: возврат {Key} {Amount} — {Result}, ответ потерян", request.PaymentId, request.Key, request.Amount, result);
            return null;
        }
        log.LogInformation("{PaymentId} банк: возврат {Key} {Amount} — {Result}", request.PaymentId, request.Key, request.Amount, result);
        return new OperationAnswer(result);
    }

    public StatusAnswer RefundStatus(string key) => Status("возврат", key, state.Refunds);

    /// <summary>Списывает с баланса продавца сколько есть, но не больше суммы.</summary>
    public DebitAnswer Debit(DebitRequest request)
    {
        decimal debited;
        lock (gate)
        {
            if (!state.Debits.TryGetValue(request.Key, out debited))
            {
                var balance = state.Balances.GetValueOrDefault(request.CounterpartyId, (request.Emulate ?? new Emulation()).SellerBalance);
                debited = Math.Min(balance, request.Amount);
                state.Balances[request.CounterpartyId] = balance - debited;
                state.Debits[request.Key] = debited;
                Save();
            }
        }
        log.LogInformation("{PaymentId} банк: с продавца {CounterpartyId} списано {Debited} из {Amount} ({Key})",
            request.PaymentId, request.CounterpartyId, debited, request.Amount, request.Key);
        return new DebitAnswer(debited);
    }

    // вызывается под gate
    private string HoldArrived(HoldRequest request)
    {
        if (state.VoidedHolds.Contains(request.Key))
        {
            log.LogWarning("{PaymentId} банк: заморозка по ключу {Key} пришла после отмены — ключ отменён, заморозка отклонена",
                request.PaymentId, request.Key);
            return Declined;
        }
        state.Holds.TryAdd(request.Key, request.PaymentId);
        Save();
        return Held;
    }

    // Под gate. Операция с уже известным ключом отвечает прежним результатом; новая после срока не исполняется (null).
    private string? Execute(Dictionary<string, string> operations, string key, DateTimeOffset? executeBefore, Func<string> perform)
    {
        if (operations.TryGetValue(key, out var known)) return known;
        if (executeBefore < DateTimeOffset.UtcNow) return null;
        var result = operations[key] = perform();
        state.ExecutedAt[key] = DateTimeOffset.UtcNow;
        Save();
        return result;
    }

    // Первый запрос статуса, пришедший в первую секунду после операции, её ещё не находит; позже банк её видит.
    private StatusAnswer Status(string operation, string key, Dictionary<string, string> operations)
    {
        string status;
        lock (gate)
        {
            var query = state.StatusQueries[key] = state.StatusQueries.GetValueOrDefault(key) + 1;
            Save();
            var known = operations.TryGetValue(key, out var result);
            var justExecuted = state.ExecutedAt.TryGetValue(key, out var at) && DateTimeOffset.UtcNow - at < StatusLag;
            status = known && !(query == 1 && justExecuted) ? result! : NotFound;
        }
        log.LogInformation("{PaymentId} банк: статус {Operation} {Key} — {Status}", PaymentOf(key), operation, key, status);
        return new StatusAnswer(status);
    }

    // под gate: файл заменяется целиком, поэтому после падения в нём либо старое, либо новое состояние
    private void Save()
    {
        if (stateFile is null) return;
        var temporary = stateFile + ".tmp";
        File.WriteAllText(temporary, JsonSerializer.Serialize(state));
        File.Move(temporary, stateFile, overwrite: true);
    }

    // ключ операции — paymentId:STEP
    private static string PaymentOf(string key) => key.Split(':')[0];
}
