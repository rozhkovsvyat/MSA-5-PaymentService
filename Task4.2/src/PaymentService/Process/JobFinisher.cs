using System.Collections.Concurrent;
using System.Text.Json;
using Grpc.Core;
using Zeebe.Client;

namespace PaymentService.Process;

/// <summary>Сообщает Zeebe итог задачи: завершить, бросить BPMN-ошибку, вернуть на повтор или открыть инцидент.</summary>
public sealed class JobFinisher(IZeebeClient zeebe, ProcessSettings settings, ILogger<JobFinisher> log)
{
    // сбои подряд по ключу задачи: пауза перед повтором удваивается до RetryMaxBackoff
    private readonly ConcurrentDictionary<long, int> failures = new();

    public async Task FinishAsync(JobContext job, StepResult result, CancellationToken ct)
    {
        var paymentId = job.String("paymentId") ?? "-";
        try
        {
            switch (result)
            {
                case StepResult.Deferred:
                    return;
                case StepResult.Done { Variables: null }:
                    await zeebe.NewCompleteJobCommand(job.Key).Send(ct);
                    break;
                case StepResult.Done done:
                    await zeebe.NewCompleteJobCommand(job.Key).Variables(Serialize(done.Variables)).Send(ct);
                    break;
                case StepResult.BpmnError { Variables: null } error:
                    await zeebe.NewThrowErrorCommand(job.Key).ErrorCode(error.Code).ErrorMessage(error.Message).Send(ct);
                    break;
                case StepResult.BpmnError error:
                    await zeebe.NewThrowErrorCommand(job.Key).ErrorCode(error.Code).ErrorMessage(error.Message)
                        .Variables(Serialize(error.Variables)).Send(ct);
                    break;
                case StepResult.RetryLater later:
                    await zeebe.NewFailCommand(job.Key).Retries(job.Retries).ErrorMessage(later.Reason).RetryBackOff(later.Pause).Send(ct);
                    log.LogInformation("{PaymentId} {Step}: {Reason}, спросим снова через {Pause} с", paymentId, job.Step, later.Reason, later.Pause.TotalSeconds);
                    return;
                case StepResult.Retry retry:
                    var left = Math.Max(job.Retries - 1, 0);
                    var pause = Backoff(failures.AddOrUpdate(job.Key, 1, (_, n) => n + 1));
                    await zeebe.NewFailCommand(job.Key).Retries(left).ErrorMessage(retry.Reason).RetryBackOff(pause).Send(ct);
                    if (left > 0)
                    {
                        log.LogWarning("{PaymentId} {Step}: {Reason}, повтор через {Pause} с (осталось попыток: {Left})",
                            paymentId, job.Step, retry.Reason, pause.TotalSeconds, left);
                        return;
                    }
                    log.LogError("{PaymentId} {Step}: {Reason}, попытки кончились — инцидент в Operate, нужен дежурный SRE", paymentId, job.Step, retry.Reason);
                    break;
                case StepResult.Incident incident:
                    await zeebe.NewFailCommand(job.Key).Retries(0).ErrorMessage(incident.Reason).Send(ct);
                    log.LogError("{PaymentId} {Step}: {Reason} — инцидент в Operate", paymentId, job.Step, incident.Reason);
                    break;
            }
            failures.TryRemove(job.Key, out _);
        }
        catch (RpcException e) when (e.StatusCode == StatusCode.NotFound)
        {
            // задачу уже закрыл движок: сработал таймер, граница подпроцесса или её выдали заново
            log.LogInformation("{PaymentId} {Step}: задача уже закрыта процессом, ответ не нужен", paymentId, job.Step);
        }
    }

    private TimeSpan Backoff(int failuresInRow) =>
        TimeSpan.FromTicks(Math.Min(settings.RetryBackoff.Ticks << Math.Min(failuresInRow - 1, 20), settings.RetryMaxBackoff.Ticks));

    private static string Serialize(object? variables) => JsonSerializer.Serialize(variables, JobContext.Json);
}
