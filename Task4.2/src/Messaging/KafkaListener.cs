using System.Collections.Concurrent;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Messaging;

/// <summary>Обработчик одного сообщения: топик, ключ, тело.</summary>
public delegate Task MessageHandler(string topic, string key, string value, CancellationToken ct);

/// <summary>
/// Читает один топик группой <see cref="Topics.ConsumerGroup"/>. Топик должен уже существовать: топики создаются
/// по декларациям до старта сервисов. Смещение сохраняется только после того, как сообщение обработано: если сервис
/// упал раньше, после перезапуска сообщение будет прочитано снова, поэтому обработчики должны переносить повтор.
/// Сбой обработки повторяется, пока не пройдёт. Сообщение не по контракту повтор не исправит: оно откладывается
/// в топик недоставленных (<see cref="Topics.DeadLetter"/>) с причиной в заголовке, в лог уходит ошибка.
/// </summary>
/// <param name="consumer">Домен читателя, начало имени группы: <c>payment</c>, <c>fraud-check</c>.</param>
/// <param name="maxInFlight">
/// Сколько сообщений обрабатывается одновременно. При 1 — строго по одному. Больше 1 — для обработчиков, которые
/// подолгу ждут: смещение и тогда сдвигается только за сообщением, перед которым всё уже обработано.
/// </param>
public sealed class KafkaListener(
    string bootstrapServers, string consumer, string topic, MessageHandler handle, ILogger log, int maxInFlight = 1)
    : BackgroundService
{
    private static readonly TimeSpan RetryPause = TimeSpan.FromSeconds(1);
    private readonly string groupId = Topics.ConsumerGroup(consumer, topic);
    private readonly TaskCompletionSource caughtUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // сообщения в обработке по партициям в порядке смещений; итог задачи — обработано ли сообщение
    private readonly Dictionary<TopicPartition, Queue<(long Offset, Task<bool> Work)>> inFlight = [];
    // до какого смещения (не включая) каждая партиция обработана
    private readonly ConcurrentDictionary<TopicPartition, long> processedUpTo = new();
    private readonly Lazy<IAdminClient> admin = new(() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build());

    public string Topic => topic;

    public string GroupId => groupId;

    /// <summary>Завершается, когда обработано всё, что лежало в топике на момент подключения.</summary>
    public Task CaughtUp => caughtUp.Task;

    /// <summary>
    /// Ждёт, пока обработано всё, что лежит в топике на момент вызова: решение не принимается, пока прочитанный,
    /// но ещё не обработанный ответ стоит в очереди.
    /// </summary>
    /// <returns><c>false</c>, если за <paramref name="timeout"/> слушатель не дошёл до конца топика.</returns>
    public async Task<bool> WaitProcessedAsync(TimeSpan timeout, CancellationToken ct)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var partitions = admin.Value.GetMetadata(topic, timeout).Topics.Single().Partitions
            .Select(p => new TopicPartitionOffsetSpec { TopicPartition = new TopicPartition(topic, p.PartitionId), OffsetSpec = OffsetSpec.Latest() });
        var ends = (await admin.Value.ListOffsetsAsync(partitions, new ListOffsetsOptions { RequestTimeout = timeout }))
            .ResultInfos.Select(r => r.TopicPartitionOffsetError).ToList();
        while (ends.Any(e => processedUpTo.GetValueOrDefault(e.TopicPartition) < e.Offset.Value))
        {
            if (clock.Elapsed >= timeout) return false;
            await Task.Delay(TimeSpan.FromMilliseconds(20), ct);
        }
        return true;
    }

    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.Factory.StartNew(() => RunAsync(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken ct)
    {
        using var deadLetters = new ProducerBuilder<string?, string?>(new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 5000,
        }).Build();
        var assigned = false;
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
            SocketNagleDisable = true,
            // упавший экземпляр отдаёт партиции через 10 с, а не через 45 с по умолчанию: всё это время команды
            // и ответы его партиций ждут, а сроки проверок идут
            SessionTimeoutMs = 10_000,
        })
            .SetPartitionsAssignedHandler((_, _) => assigned = true)
            // смещение отданной партиции уже не сохранить: её сообщения прочитает тот, кому она досталась
            .SetPartitionsRevokedHandler((_, revoked) => revoked.ForEach(p => inFlight.Remove(p.TopicPartition)))
            .Build();
        consumer.Subscribe(topic);
        Dictionary<TopicPartition, long>? backlog = null; // до какого смещения нужно дочитать каждую партицию
        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    Start(consumer.Consume(TimeSpan.FromMilliseconds(200)), deadLetters, ct);
                    if (assigned && backlog is null) backlog = Backlog(consumer);
                    StoreProcessed(consumer, backlog);
                    var paused = false;
                    try
                    {
                        while (InFlightCount >= maxInFlight && !ct.IsCancellationRequested)
                        {
                            var running = inFlight.Values.SelectMany(q => q).Select(m => m.Work).Where(w => !w.IsCompleted).ToList();
                            if (running.Count == 0) break;
                            await Task.WhenAny(Task.WhenAny(running), Task.Delay(RetryPause, ct));
                            StoreProcessed(consumer, backlog);
                            if (InFlightCount < maxInFlight) break;
                            // Обработка затянулась (например, повторы при недоступной базе): партиции на паузе, но Consume
                            // вызывается, иначе брокер через max.poll.interval сочтёт слушателя зависшим и отдаст партицию
                            // заново — сообщение в обработке прочиталось бы второй раз.
                            if (!paused) consumer.Pause(consumer.Assignment);
                            paused = true;
                            Start(consumer.Consume(TimeSpan.Zero), deadLetters, ct);
                        }
                    }
                    finally
                    {
                        if (paused) consumer.Resume(consumer.Assignment);
                    }
                    if (backlog is { Count: 0 } && caughtUp.TrySetResult())
                        log.LogInformation("Kafka: {Group} дочитал {Topic}", groupId, topic);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception e) when (!ct.IsCancellationRequested)
                {
                    log.LogWarning("Kafka: {Group} не читает {Topic} ({Reason}), повтор", groupId, topic, e.Message);
                    await Task.Delay(RetryPause, ct).ContinueWith(_ => { }, CancellationToken.None);
                }
            }
        }
        finally
        {
            try { StoreProcessed(consumer, backlog); } catch (Exception) { /* не сохранённое прочитаем снова после перезапуска */ }
            // без брокера Close ждёт долго: остановку сервиса он держать не должен
            await Task.WhenAny(Task.Run(consumer.Close, CancellationToken.None), Task.Delay(TimeSpan.FromSeconds(3), CancellationToken.None));
        }
    }

    private int InFlightCount => inFlight.Values.Sum(q => q.Count);

    public override void Dispose()
    {
        if (admin.IsValueCreated) admin.Value.Dispose();
        base.Dispose();
    }

    /// <summary>Ставит прочитанное сообщение в очередь своей партиции и запускает его обработку.</summary>
    private void Start(ConsumeResult<string, string>? record, IProducer<string?, string?> deadLetters, CancellationToken ct)
    {
        if (record is null) return;
        if (!inFlight.TryGetValue(record.TopicPartition, out var queue)) inFlight[record.TopicPartition] = queue = new();
        queue.Enqueue((record.Offset.Value, Task.Run(() => ProcessAsync(record, deadLetters, ct), CancellationToken.None)));
    }

    /// <returns><c>true</c> — сообщение обработано или отложено в топик недоставленных; <c>false</c> — сервис останавливается.</returns>
    private async Task<bool> ProcessAsync(ConsumeResult<string, string> record, IProducer<string?, string?> deadLetters, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await handle(record.Topic, record.Message.Key, record.Message.Value, ct);
                return true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return false;
            }
            catch (UnreadableMessageException e)
            {
                if (await DeadLetterAsync(record, e.Message, deadLetters, ct)) return true;
            }
            catch (Exception e)
            {
                log.LogWarning("Kafka: сообщение {Topic}@{Offset} не обработано ({Reason}), повтор через {Pause} с",
                    record.Topic, record.Offset.Value, e.Message, RetryPause.TotalSeconds);
            }
            try
            {
                await Task.Delay(RetryPause, ct);
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        }
        return false;
    }

    private async Task<bool> DeadLetterAsync(ConsumeResult<string, string> record, string reason, IProducer<string?, string?> producer, CancellationToken ct)
    {
        var target = Topics.DeadLetter(record.Topic);
        var source = $"{record.Topic}/{record.Partition.Value}@{record.Offset.Value}";
        try
        {
            await producer.ProduceAsync(target, new Message<string?, string?>
            {
                Key = record.Message.Key,
                Value = record.Message.Value,
                Headers = new Headers
                {
                    { "source", Encoding.UTF8.GetBytes(source) },
                    { "consumer-group", Encoding.UTF8.GetBytes(groupId) },
                    { "reason", Encoding.UTF8.GetBytes(reason) },
                },
            }, ct);
            log.LogError("Kafka: сообщение {Source} (ключ {Key}) не по контракту: {Reason} — отложено в {Target}, нужен разбор",
                source, record.Message.Key ?? "-", reason, target);
            return true;
        }
        catch (ProduceException<string?, string?> e)
        {
            log.LogWarning("Kafka: сообщение {Source} не по контракту, отложить в {Target} не удалось ({Reason}), повтор",
                source, target, e.Error.Reason);
            return false;
        }
    }

    /// <summary>Сдвигает смещение каждой партиции за обработанные подряд сообщения.</summary>
    private void StoreProcessed(IConsumer<string, string> consumer, Dictionary<TopicPartition, long>? backlog)
    {
        foreach (var (partition, queue) in inFlight)
        {
            long? next = null;
            while (queue.TryPeek(out var head) && head.Work.IsCompletedSuccessfully && head.Work.Result)
            {
                queue.Dequeue();
                next = head.Offset + 1;
            }
            if (next is not { } offset) continue;
            consumer.StoreOffset(new TopicPartitionOffset(partition, offset));
            processedUpTo[partition] = offset;
            if (backlog is not null && backlog.TryGetValue(partition, out var end) && offset >= end) backlog.Remove(partition);
        }
    }

    private Dictionary<TopicPartition, long> Backlog(IConsumer<string, string> consumer)
    {
        var backlog = new Dictionary<TopicPartition, long>();
        var committed = consumer.Committed(consumer.Assignment, TimeSpan.FromSeconds(5)).ToDictionary(c => c.TopicPartition, c => c.Offset);
        foreach (var partition in consumer.Assignment)
        {
            var watermarks = consumer.QueryWatermarkOffsets(partition, TimeSpan.FromSeconds(5));
            var start = committed.TryGetValue(partition, out var offset) && !offset.IsSpecial ? offset.Value : watermarks.Low.Value;
            processedUpTo.TryAdd(partition, start);
            if (watermarks.High.Value > start) backlog[partition] = watermarks.High.Value;
        }
        return backlog;
    }
}
