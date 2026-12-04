using Messaging;

namespace PaymentService.Process;

/// <summary>
/// Ответ антифрода «ручная проверка», пришедший после срока, когда платёж уже идёт по cut-off. Платёж не
/// останавливается: безопасность получает уведомление и разбирает его постфактум, при мошенничестве — возврат
/// постфактум. Так же Stripe Radar проводит платежи, отправленные на ручную проверку. Проверка вызывается с двух
/// сторон — из сверки решений перед переводом и при получении ответа после неё; уведомление с одним ключом
/// Notification Service доставляет один раз.
/// </summary>
public sealed class LateManualReviews(IMessagePublisher bus, ILogger<LateManualReviews> log)
{
    public async Task NotifySecurityAsync(string paymentId, CancellationToken ct)
    {
        await bus.PublishAsync(Topics.NotificationCommand, paymentId,
            new NotificationCommand($"{paymentId}:LATE_MANUAL_REVIEW", paymentId, "служба безопасности",
                "антифрод запросил ручную проверку уже после срока: платёж проводится по cut-off, разобрать его постфактум"), ct);
        log.LogWarning("{PaymentId} антифрод запросил ручную проверку после срока → платёж проводится, безопасность разберёт его постфактум",
            paymentId);
    }
}
