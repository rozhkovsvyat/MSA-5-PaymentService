using System.Collections.Concurrent;
using System.Text;
using Bank;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Messaging;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Testcontainers.Kafka;
using Xunit;

namespace PaymentService.Tests;

/// <summary>
/// Kafka в контейнере, общая для класса тестов. Как на стенде, брокер сам топики не создаёт: их создаёт фикстура
/// по декларациям из <c>kafka-topics/</c>, поэтому сообщение в необъявленный топик тест не пропустит.
/// </summary>
public sealed class Kafka : IAsyncLifetime
{
    private readonly KafkaContainer container = new KafkaBuilder("confluentinc/cp-kafka:7.5.0")
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .Build();

    public string BootstrapServers => container.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        await container.StartAsync();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();
        await admin.CreateTopicsAsync(TopicDeclaration.All.Select(t => new TopicSpecification
        {
            Name = t.Name,
            NumPartitions = t.Partitions,
            ReplicationFactor = t.ReplicationFactor,
            Configs = t.Configs.ToDictionary(),
        }));
    }

    public ValueTask DisposeAsync() => container.DisposeAsync();
}

/// <summary>
/// Обмен через Kafka на настоящем брокере: смещение сдвигается только за обработанным сообщением, сообщение
/// не по контракту откладывается в топик недоставленных и не задерживает следующие.
/// </summary>
public sealed class MessagingTests(Kafka kafka) : IClassFixture<Kafka>
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task Unreadable_message_goes_to_the_dead_letter_topic_and_does_not_block_the_next_one()
    {
        var run = Guid.NewGuid().ToString("N");
        var handled = new TaskCompletionSource<BankOperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = Listener("dlq-" + run, Topics.BankOperationResult, (_, key, value, _) =>
        {
            if (!key.StartsWith(run)) return Task.CompletedTask;
            handled.TrySetResult(MessageJson.Read<BankOperationResult>(value));
            return Task.CompletedTask;
        });
        await ProduceAsync(Topics.BankOperationResult, (run + ":broken", "{\"correlationId\": \"c-1\""),
            (run + ":no-status", """{"correlationId":"c-2","operation":"TRANSFER","paymentId":"p","idempotencyKey":"p:T","askedAt":"2026-11-30T10:00:00Z"}"""),
            (run + ":good", """{"correlationId":"c-3","operation":"TRANSFER","paymentId":"p","idempotencyKey":"p:T","status":"FULFILLED","askedAt":"2026-11-30T10:00:00Z"}"""));

        await listener.StartAsync(Ct);
        try
        {
            (await handled.Task.WaitAsync(Wait, Ct)).CorrelationId.ShouldBe("c-3", "следующее сообщение обработано, битые его не задержали");
        }
        finally
        {
            await listener.StopAsync(CancellationToken.None);
        }

        var dead = await ReadAsync(Topics.DeadLetter(Topics.BankOperationResult), run, 2);
        dead.Keys.ShouldBe([run + ":broken", run + ":no-status"], ignoreOrder: true);
        dead[run + ":no-status"].ShouldContain("status", Case.Insensitive, "в заголовке reason — какое поле нарушает контракт");
    }

    [Fact]
    public async Task Message_still_in_progress_is_read_again_after_a_crash_even_if_later_ones_finished()
    {
        var run = Guid.NewGuid().ToString("N");
        var group = "in-flight-" + run;
        var firstRun = new ConcurrentQueue<string>();
        var fastDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = Listener(group, Topics.FraudCheckCommand, async (_, key, _, ct) =>
        {
            if (!key.StartsWith(run)) return;
            firstRun.Enqueue(key);
            if (key.EndsWith(":slow")) await Task.Delay(Timeout.Infinite, ct); // проверка ждёт провайдера, сервис падает
            else fastDone.TrySetResult();
        }, maxInFlight: 8);
        await ProduceAsync(Topics.FraudCheckCommand, (run + ":slow", "{}"), (run + ":fast", "{}"));

        await listener.StartAsync(Ct);
        await fastDone.Task.WaitAsync(Wait, Ct);
        await listener.StopAsync(CancellationToken.None);
        firstRun.ShouldBe([run + ":slow", run + ":fast"], ignoreOrder: true);

        // смещение не ушло дальше незаконченной команды: после перезапуска снова читаются обе
        var slowAgain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var restarted = Listener(group, Topics.FraudCheckCommand, (_, key, _, _) =>
        {
            if (key == run + ":slow") slowAgain.TrySetResult();
            return Task.CompletedTask;
        }, maxInFlight: 8);
        await restarted.StartAsync(Ct);
        try
        {
            await slowAgain.Task.WaitAsync(Wait, Ct);
        }
        finally
        {
            await restarted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Waiting_for_a_topic_is_not_over_while_an_answer_in_it_is_unprocessed()
    {
        var run = Guid.NewGuid().ToString("N");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = Listener("wait-" + run, Topics.FraudCheckResult, async (_, key, _, ct) =>
        {
            if (key == run + ":slow") await release.Task.WaitAsync(ct); // слушатель отстал на этом ответе
        });
        await listener.StartAsync(Ct);
        try
        {
            await listener.CaughtUp.WaitAsync(Wait, Ct);
            await ProduceAsync(Topics.FraudCheckResult, (run + ":slow", "{}"), (run + ":deny", "{}"));

            (await listener.WaitProcessedAsync(TimeSpan.FromSeconds(1), Ct))
                .ShouldBeFalse("ответ лежит в Kafka, но ещё не обработан");
            release.SetResult();
            (await listener.WaitProcessedAsync(Wait, Ct)).ShouldBeTrue();
        }
        finally
        {
            await listener.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void Strict_reading_rejects_a_message_without_required_fields()
    {
        Should.Throw<UnreadableMessageException>(() => MessageJson.Read<NotificationCommand>("""{"key":"k","paymentId":"p","recipient":"client"}"""));
        Should.Throw<UnreadableMessageException>(() => MessageJson.Read<NotificationCommand>("""{"key":null,"paymentId":"p","recipient":"client","text":"t"}"""));
        Should.Throw<UnreadableMessageException>(() => MessageJson.Read<NotificationCommand>("null"));
        MessageJson.Read<NotificationCommand>("""{"key":"k","paymentId":"p","recipient":"client","text":"t"}""").EmulateFailures.ShouldBe(0);
    }

    [Fact]
    public async Task Bank_restarted_after_a_lost_transfer_answer_reports_the_transfer_as_done()
    {
        var file = Path.Combine(Path.GetTempPath(), $"bank-{Guid.NewGuid():N}.json");
        try
        {
            var bank = new BankStandIn(NullLogger<BankStandIn>.Instance, file);
            bank.Transfer(new TransferRequest("p-1:TRANSFER_TO_COUNTERPARTY", "p-1", "seller-1", Emulate: new Emulation(Transfer: "LOST")))
                .ShouldBeNull("перевод выполнен, ответ потерян");

            await Task.Delay(TimeSpan.FromSeconds(1.2), Ct); // банк лежал дольше, чем операция бывает не видна в статусе
            var restarted = new BankStandIn(NullLogger<BankStandIn>.Instance, file);
            restarted.TransferStatus("p-1:TRANSFER_TO_COUNTERPARTY").Status
                .ShouldBe("DONE", "первый же запрос статуса после перезапуска находит перевод: «не найден» значил бы разморозку переведённых денег");
        }
        finally
        {
            File.Delete(file);
        }
    }

    [Fact]
    public void Bank_refuses_to_release_money_already_transferred_to_the_seller()
    {
        var bank = new BankStandIn(NullLogger<BankStandIn>.Instance);
        bank.Hold(new HoldRequest("p-2:HOLD_FUNDS", "p-2", 100m, "RUB"))!.Result.ShouldBe("HELD");
        bank.Transfer(new TransferRequest("p-2:TRANSFER_TO_COUNTERPARTY", "p-2", "seller-2"))!.Result.ShouldBe("DONE");

        bank.Release(new ReleaseRequest("p-2:RELEASE_FUNDS", "p-2")).ShouldBe(ReleaseOutcome.AlreadyTransferred);
    }

    /// <param name="consumer">Начало имени группы: у каждого теста своя группа.</param>
    private KafkaListener Listener(string consumer, string topic, MessageHandler handle, int maxInFlight = 1) =>
        new(kafka.BootstrapServers, consumer, topic, handle, NullLogger.Instance, maxInFlight);

    private async Task ProduceAsync(string topic, params (string Key, string Value)[] messages)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        foreach (var (key, value) in messages)
            await producer.ProduceAsync(topic, new Message<string, string> { Key = key, Value = value }, Ct);
    }

    /// <returns>Ключ сообщения → причина из заголовка reason.</returns>
    private async Task<Dictionary<string, string>> ReadAsync(string topic, string run, int count)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = "reader-" + Guid.NewGuid().ToString("N"),
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Subscribe(topic);
        var found = new Dictionary<string, string>();
        var until = DateTime.UtcNow + Wait;
        while (found.Count < count && DateTime.UtcNow < until)
        {
            var record = await Task.Run(() => consumer.Consume(TimeSpan.FromMilliseconds(500)), Ct);
            if (record?.Message.Key?.StartsWith(run) == true)
                found[record.Message.Key] = Encoding.UTF8.GetString(record.Message.Headers.GetLastBytes("reason"));
        }
        consumer.Close();
        return found;
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;
}
