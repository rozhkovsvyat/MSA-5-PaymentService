using Messaging;

namespace PaymentService.Process;

/// <summary>
/// Слушатели ответов, которые ждёт процесс: ответы проверок и результаты банка. У каждого топика своя группа
/// потребителей: <c>payment__fraud-check__operation-result</c> и <c>payment__bank__operation-result</c>.
/// </summary>
public sealed class ResultListeners(KafkaListener checks, KafkaListener bank)
{
    /// <summary>Ответы FraudCheck Service.</summary>
    public KafkaListener Checks => checks;

    /// <summary>Результаты команд сервису интеграции с банком.</summary>
    public KafkaListener Bank => bank;

    /// <summary>Завершается, когда оба слушателя дочитали то, что лежало в топиках на момент подключения.</summary>
    public Task CaughtUp => Task.WhenAll(checks.CaughtUp, bank.CaughtUp);
}
