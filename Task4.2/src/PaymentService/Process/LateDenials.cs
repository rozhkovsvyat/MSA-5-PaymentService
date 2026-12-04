using PaymentService.FraudCheck;
using PaymentService.Payments;

namespace PaymentService.Process;

/// <summary>
/// Запрет проверки, который пришёл после срока. До перевода его видит сверка решений, после перевода он запускает
/// возврат постфактум. Проверка вызывается с двух сторон — когда сохранён запрет и когда платёж проведён, —
/// поэтому при любом порядке этих событий второе увидит первое.
/// </summary>
public sealed class LateDenials(CheckDecisions decisions, PaymentOperations payments, RefundMessages refunds, ILogger<LateDenials> log)
{
    public async Task RefundIfDeniedAsync(string paymentId, CancellationToken ct)
    {
        if (!(await decisions.GetAsync(paymentId, ct)).Values.Contains("DENY")) return;
        if (await payments.GetAsync(paymentId, ct) is not { Status: PaymentStatus.Completed }) return;
        try
        {
            if (await refunds.PublishFraudDetectedAsync(paymentId, new FraudDetectedRequest(), ct))
                log.LogWarning("{PaymentId} запрет проверки пришёл после перевода → запущен возврат постфактум", paymentId);
        }
        catch (RefundNotAllowedException)
        {
            // возврат по этому платежу уже выполнен
        }
    }
}
