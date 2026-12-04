using System.Reflection;
using Grpc.Core;
using Messaging;
using Zeebe.Client;
using Zeebe.Client.Api.Responses;
using Zeebe.Client.Api.Worker;

namespace PaymentService.Process;

using Handler = Func<JobContext, CancellationToken, Task<StepResult>>;

/// <summary>Подключается к Zeebe и открывает job worker на каждый тип задачи обоих процессов.</summary>
public sealed class JobWorkers(
    IZeebeClient zeebe, PaymentSteps payments, CheckSteps checks, NotificationSteps notifications, RefundSteps refunds,
    ProcessModels models, ResultListeners results, JobFinisher finisher, IEnumerable<IJobObserver> observers, ProcessSettings settings,
    ILogger<JobWorkers> log) : BackgroundService
{
    private static readonly TimeSpan JobTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Через сколько шаг снова пробует отправить команду, если Kafka не подтвердила запись.</summary>
    public static readonly TimeSpan BrokerOutagePause = TimeSpan.FromSeconds(5);
    private readonly List<IJobWorker> workers = [];

    /// <summary>Типы задач, у которых есть обработчик.</summary>
    public static IReadOnlyList<string> JobTypes { get; } = [.. StepClasses.SelectMany(HandlerMethods).Select(m => m.Type)];

    private static Type[] StepClasses => [typeof(PaymentSteps), typeof(CheckSteps), typeof(NotificationSteps), typeof(RefundSteps)];

    private static IEnumerable<(string Type, MethodInfo Method)> HandlerMethods(Type steps) =>
        steps.GetMethods().Select(m => (m.GetCustomAttribute<JobTypeAttribute>()?.Type, m))
            .Where(x => x.Type is not null).Select(x => (x.Type!, x.m));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topology = await WaitForGatewayAsync(stoppingToken);
        log.LogInformation("подключён к Zeebe {Version}", topology.GatewayVersion);
        await models.DeployAsync(stoppingToken);
        // сначала дочитываются ответы проверок и результаты банка, пришедшие, пока сервис не работал:
        // иначе шаг после перезапуска принял бы решение, не увидев уже полученный запрет
        await results.CaughtUp.WaitAsync(stoppingToken);
        foreach (var steps in new object[] { payments, checks, notifications, refunds })
        foreach (var (type, method) in HandlerMethods(steps.GetType()))
        {
            var handler = method.CreateDelegate<Handler>(steps);
            // задачу, которая ждёт результат банка, Zeebe выдаёт заново, если результат не пришёл за BankAnswerTimeout
            var timeout = BankResults.JobTypes.Contains(type) ? settings.BankAnswerTimeout : JobTimeout;
            workers.Add(zeebe.NewWorker()
                .JobType(type)
                .Handler((_, job) => RunAsync(job, handler, stoppingToken))
                .MaxJobsActive(32)
                .HandlerThreads(4)
                .Timeout(timeout)
                .PollInterval(TimeSpan.FromMilliseconds(100))
                .StreamEnabled(true)
                // срок активации задач, пришедших потоком, задаёт StreamTimeout; без него шлюз 8.5 отклоняет поток
                .StreamTimeout(timeout)
                .Name("payment-service")
                .Open());
        }
        log.LogInformation("обработчики шагов: {Types}", string.Join(", ", JobTypes));
        await Task.Delay(Timeout.Infinite, stoppingToken).ContinueWith(_ => { }, CancellationToken.None);
    }

    public override void Dispose()
    {
        foreach (var worker in workers) worker.Dispose();
        base.Dispose();
    }

    private async Task<ITopology> WaitForGatewayAsync(CancellationToken ct)
    {
        while (true)
        {
            try
            {
                return await zeebe.TopologyRequest().Send(TimeSpan.FromSeconds(5), ct);
            }
            catch (RpcException e) when (!ct.IsCancellationRequested)
            {
                log.LogInformation("Zeebe ещё недоступен ({Status}), жду", e.StatusCode);
                await Task.Delay(TimeSpan.FromSeconds(3), ct);
            }
        }
    }

    private async Task RunAsync(IJob zeebeJob, Handler handler, CancellationToken ct)
    {
        var job = JobContext.From(zeebeJob);
        foreach (var observer in observers) observer.Observe(job);
        StepResult result;
        try
        {
            result = await handler(job, ct);
        }
        catch (MessageNotPublishedException e)
        {
            // Kafka недоступна: шаг ждёт её без траты попыток, а не уходит в инцидент
            result = new StepResult.RetryLater(e.Message, BrokerOutagePause);
        }
        catch (Exception e)
        {
            result = new StepResult.Retry(e.Message);
        }
        await finisher.FinishAsync(job, result, ct);
    }
}
