using System.Text.Json;
using Grpc.Core;
using Messaging;
using PaymentService.FraudCheck;
using PaymentService.Payments;
using Zeebe.Client;

namespace PaymentService.Process;

/// <summary>
/// Ответы FraudCheck Service из Kafka. Решение сохраняется у Payment Service и передаётся процессу сообщением.
/// Ответ, пришедший после срока, процесс уже не ждёт, но сохранённое решение увидит повторная сверка перед переводом.
/// </summary>
public sealed class CheckResults(IZeebeClient zeebe, CheckDecisions decisions, PaymentOperations payments, LateDenials lateDenials,
    LateManualReviews lateManualReviews, ILogger<CheckResults> log)
{
    public const string FraudMessage = "fraud-check-result";
    public const string ExternalMessage = "external-check-result";

    // ответ может прийти раньше, чем процесс дойдёт до ожидания: сообщение подождёт подписку
    private static readonly TimeSpan MessageTimeToLive = TimeSpan.FromSeconds(30);

    /// <exception cref="UnreadableMessageException">Ответ не по контракту.</exception>
    public async Task HandleAsync(FraudCheckResult result, CancellationToken ct)
    {
        // ответ, которого схема не знает, остановил бы процесс на развилке: такой ответ не по контракту
        var known = result.Type switch
        {
            FraudCheckResult.FraudChecked => result.Decision is "ALLOW" or "DENY" or "MANUAL",
            FraudCheckResult.ExternalChecked => result.Decision is null or "ALLOW" or "DENY",
            _ => false,
        };
        if (!known) throw new UnreadableMessageException($"ответ {result.Type} с решением {result.Decision ?? "null"}");
        if (await payments.GetAsync(result.PaymentId, ct) is not { } payment)
            throw new UnreadableMessageException($"ответ {result.Type} по неизвестному платежу {result.PaymentId}");
        if (result.Type == FraudCheckResult.FraudChecked && result.Decision is { } fraud)
        {
            // первый ответ антифрода «ручная проверка»; повтор ответа или ответ после решения оператора — не новость
            var firstManual = fraud == "MANUAL" && (await decisions.GetAsync(result.PaymentId, ct)).GetValueOrDefault(CheckDecisions.Fraud) is null;
            // платёж уже прошёл проверки по cut-off: оператора он не ждёт, его разбирают постфактум. Уведомление уходит
            // до записи решения: если запись не дойдёт, повтор сообщения снова увидит первый ответ
            if (firstManual && payment.Status is PaymentStatus.CutOffApproved or PaymentStatus.Transferring
                    or PaymentStatus.TransferStatusUnknown or PaymentStatus.Completed)
                await lateManualReviews.NotifySecurityAsync(result.PaymentId, ct);
            else if (firstManual)
                await payments.MarkManualReviewAsync(result.PaymentId, ct);
            await decisions.SaveAsync(result.PaymentId, CheckDecisions.Fraud, fraud, ct);
            log.LogInformation("{PaymentId} ответ антифрода: {Decision}", result.PaymentId, fraud);
            await PublishAsync(FraudMessage, result.PaymentId, new { fraudDecision = fraud }, ct);
        }
        else if (result.Type == FraudCheckResult.ExternalChecked)
        {
            var aml = result.AmlSource switch
            {
                "provider" => $"AML {result.Aml}",
                "cache" => $"AML-провайдер молчал, AML {result.Aml} из кеша",
                _ => "AML-провайдер молчал, в кеше AML нет",
            };
            if (result.Decision is not { } external)
            {
                log.LogWarning("{PaymentId} ответ внешних проверок неполный ({Aml}, лимиты и GeoRisk {Limits}), запрета нет — действует срок",
                    result.PaymentId, aml, result.LimitsAndGeo ?? "нет ответа");
                return;
            }
            await decisions.SaveAsync(result.PaymentId, CheckDecisions.External, external, ct);
            log.LogInformation("{PaymentId} ответ внешних проверок: {Decision} ({Aml}, лимиты и GeoRisk {Limits})",
                result.PaymentId, external, aml, result.LimitsAndGeo ?? "нет ответа");
            await PublishAsync(ExternalMessage, result.PaymentId, new { externalDecision = external }, ct);
        }
        if (result.Decision == "DENY") await lateDenials.RefundIfDeniedAsync(result.PaymentId, ct);
    }

    private async Task PublishAsync(string message, string paymentId, object variables, CancellationToken ct)
    {
        try
        {
            await zeebe.NewPublishMessageCommand().MessageName(message).CorrelationKey(paymentId)
                .MessageId($"{paymentId}:{message}").TimeToLive(MessageTimeToLive)
                .Variables(JsonSerializer.Serialize(variables, JobContext.Json)).Send(ct);
        }
        catch (RpcException e) when (e.StatusCode == StatusCode.AlreadyExists)
        {
            log.LogInformation("{PaymentId} {Message}: повтор ответа, процессу он уже передан", paymentId, message);
        }
    }
}
