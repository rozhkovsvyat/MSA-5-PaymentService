using System.Collections.Concurrent;
using System.Xml;
using Messaging;

namespace FraudCheckService.Checks;

/// <summary>
/// Антифрод, внешние проверки и итоговые решения по платежу. О процессе платежа сервис не знает: на каждую команду
/// проверки он отвечает решением в топик результатов и хранит итоговое решение по платежу. Команда обработана,
/// когда ответ опубликован: если сервис упал раньше, после перезапуска он проверит платёж заново, и опоздавший
/// запрет всё равно дойдёт до Payment Service.
/// </summary>
public sealed class FraudChecks(AmlScreeningCache amlCache, IMessagePublisher publisher, TimeSpan responseMargin, ILogger<FraudChecks> log)
{
    // LATE_DENY и LATE_MANUAL: правила срабатывают после срока ответа, когда перевод продавцу уже выполнен
    private static readonly TimeSpan LateAnswerDelay = TimeSpan.FromSeconds(2);
    // если вызывающий срок не передал, ждать провайдеров дольше этого незачем
    private static readonly TimeSpan DefaultAnswerTime = TimeSpan.FromSeconds(5);

    private readonly ConcurrentDictionary<string, string> fraudDecisions = new();
    private readonly ConcurrentDictionary<string, bool> externalDenials = new();

    /// <exception cref="UnreadableMessageException">Команда не по контракту.</exception>
    public async Task HandleAsync(string topic, string key, string value, CancellationToken ct)
    {
        var command = MessageJson.Read<FraudCheckCommand>(value);
        switch (command.Type)
        {
            case FraudCheckCommand.RequestFraudCheck:
                await CheckFraudAsync(command, ct);
                break;
            case FraudCheckCommand.RequestExternalCheck:
                await CheckExternalAsync(command, ct);
                break;
            case FraudCheckCommand.RecordReviewDecision:
                RecordReview(command);
                break;
            default:
                throw new UnreadableMessageException($"неизвестная команда {command.Type}");
        }
    }

    private async Task CheckFraudAsync(FraudCheckCommand command, CancellationToken ct)
    {
        var behaviour = command.Emulate ?? new ProviderBehaviour();
        var decision = behaviour.Fraud;
        if (decision == "SILENT")
        {
            log.LogInformation("{PaymentId} антифрод: провайдер молчит, ответа нет", command.PaymentId);
            return;
        }
        if (decision is "LATE_DENY" or "LATE_MANUAL")
        {
            var late = decision == "LATE_DENY" ? "DENY" : "MANUAL";
            if (late == "DENY") fraudDecisions[command.PaymentId] = late;
            log.LogInformation("{PaymentId} антифрод: решение {Decision} готово, ответ уйдёт уже после срока", command.PaymentId, late);
            await Task.Delay(Until((command.AnswerBy ?? DateTimeOffset.UtcNow) + LateAnswerDelay), ct);
            await PublishAsync(new FraudCheckResult(FraudCheckResult.FraudChecked, command.PaymentId, late), ct);
            log.LogInformation("{PaymentId} антифрод: {Decision} (после срока)", command.PaymentId, late);
            return;
        }
        // запрет окончателен: повторная проверка его не отменяет
        if (decision == "DENY") fraudDecisions[command.PaymentId] = decision;
        else if (decision != "MANUAL") fraudDecisions.TryAdd(command.PaymentId, decision);
        if (fraudDecisions.GetValueOrDefault(command.PaymentId) == "DENY") decision = "DENY";
        if (behaviour.FraudDelay is { } delay)
        {
            log.LogInformation("{PaymentId} антифрод: решение {Decision} готово, ответ уйдёт через {Delay}", command.PaymentId, decision, delay);
            await Task.Delay(XmlConvert.ToTimeSpan(delay), ct);
        }
        // повтор — тот же ответ ещё раз, как у отправителя, который не дождался подтверждения записи
        for (var copy = 0; copy <= behaviour.FraudDuplicates; copy++)
            await PublishAsync(new FraudCheckResult(FraudCheckResult.FraudChecked, command.PaymentId, decision), ct);
        log.LogInformation("{PaymentId} антифрод: {Decision}{Copies}", command.PaymentId, decision,
            behaviour.FraudDuplicates > 0 ? $" (ответ опубликован {behaviour.FraudDuplicates + 1} раза)" : "");
    }

    /// <summary>
    /// AML-скрининг пары клиент–продавец и проверки лимитов и GeoRisk платежа. Отвечает чуть раньше срока команды:
    /// если AML-провайдер не успел, берётся последний известный результат из кеша; лимиты и GeoRisk не кешируются.
    /// </summary>
    private async Task CheckExternalAsync(FraudCheckCommand command, CancellationToken ct)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        // команда, прочитанная уже после срока (например, после перезапуска), процессу всё равно нужна: опоздавший
        // запрет увидит сверка или он запустит возврат. Провайдерам тогда даётся обычное время на ответ
        var answerBy = command.AnswerBy - responseMargin is { } due && due > DateTimeOffset.UtcNow ? due : DateTimeOffset.UtcNow + DefaultAnswerTime;
        deadline.CancelAfter(Until(answerBy));

        var behaviour = command.Emulate ?? new ProviderBehaviour();
        var started = System.Diagnostics.Stopwatch.StartNew();
        var cached = amlCache.GetAsync(command.ClientId, command.CounterpartyId);
        var delay = behaviour.ExternalDelay is { } d ? XmlConvert.ToTimeSpan(d) : TimeSpan.Zero;
        var amlAnswer = ProviderAsync(behaviour.Aml, delay, deadline.Token);
        var limitsAnswer = ProviderAsync(behaviour.Limits, delay, deadline.Token);

        var aml = await amlAnswer;
        var source = "provider";
        if (aml is not null) await amlCache.PutAsync(command.ClientId, command.CounterpartyId, aml);
        else (aml, source) = await cached is { } last ? (last, "cache") : (null, "none");

        var limits = await limitsAnswer;
        if (aml == "DENY" || limits == "DENY") externalDenials[command.PaymentId] = true;
        var decision = externalDenials.ContainsKey(command.PaymentId) ? "DENY"
            : aml is not null && limits is not null ? "ALLOW"
            : null;
        await PublishAsync(new FraudCheckResult(FraudCheckResult.ExternalChecked, command.PaymentId, decision, aml, source, limits), ct);
        log.LogInformation("{PaymentId} внешние проверки: AML {Aml} ({Source}), лимиты и GeoRisk {Limits}, итог {Decision}",
            command.PaymentId, aml ?? "нет ответа", source, limits ?? "нет ответа", decision ?? "неполный");

        // провайдеры не молчат, а отвечают медленно: их ответ придёт после срока, и итог всё равно уходит
        if (decision is not null || behaviour.Aml == "SILENT" || behaviour.Limits == "SILENT" || delay <= started.Elapsed) return;
        await Task.Delay(delay - started.Elapsed, ct);
        await amlCache.PutAsync(command.ClientId, command.CounterpartyId, behaviour.Aml);
        var late = behaviour.Aml == "DENY" || behaviour.Limits == "DENY" ? "DENY" : "ALLOW";
        if (late == "DENY") externalDenials[command.PaymentId] = true;
        await PublishAsync(new FraudCheckResult(FraudCheckResult.ExternalChecked, command.PaymentId, late, behaviour.Aml, "provider", behaviour.Limits), ct);
        log.LogInformation("{PaymentId} внешние проверки: провайдеры ответили после срока, итог {Decision}", command.PaymentId, late);
    }

    /// <summary>Решение оператора после ручной проверки становится итоговым, если итогового ещё нет.</summary>
    private void RecordReview(FraudCheckCommand command)
    {
        if (command.ReviewDecision is not ("ALLOW" or "DENY"))
            throw new UnreadableMessageException($"решение оператора {command.ReviewDecision ?? "не передано"}");
        var final = fraudDecisions.GetOrAdd(command.PaymentId, command.ReviewDecision);
        log.LogInformation("{PaymentId} решение оператора {Decision} сохранено, итоговое решение {Final}",
            command.PaymentId, command.ReviewDecision, final);
    }

    private Task PublishAsync(FraudCheckResult result, CancellationToken ct) =>
        publisher.PublishAsync(Topics.FraudCheckResult, result.PaymentId, result, ct);

    private static TimeSpan Until(DateTimeOffset moment)
    {
        var left = moment - DateTimeOffset.UtcNow;
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    private static async Task<string?> ProviderAsync(string answer, TimeSpan delay, CancellationToken deadline)
    {
        try
        {
            await Task.Delay(answer == "SILENT" ? Timeout.InfiniteTimeSpan : delay, deadline);
            return answer;
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }
}
