using System.Text.RegularExpressions;
using Messaging;
using Shouldly;
using Xunit;

namespace PaymentService.Tests;

/// <summary>
/// Fitness-функция <c>MessagingConventions</c>: топики, топики недоставленных и группы потребителей названы по конвенции
/// <c>&lt;домен&gt;__v&lt;версия&gt;__&lt;тип&gt;</c>. У каждого топика есть декларация в <c>kafka-topics/</c>, необъявленных
/// топиков нет. Контракты сообщений — неизменяемые записи в общей библиотеке.
/// </summary>
public sealed partial class MessagingConventions
{
    private static readonly TimeSpan Day = TimeSpan.FromDays(1);

    [GeneratedRegex(@"^[a-z]+(-[a-z]+)*__v[1-9][0-9]*__(command|operation-result|event|snapshot)$")]
    private static partial Regex TopicName();

    [GeneratedRegex(@"^[a-z]+(-[a-z]+)*__[a-z]+(-[a-z]+)*__(command|operation-result|event|snapshot)$")]
    private static partial Regex ConsumerGroupName();

    [Fact]
    public void Topics_are_named_domain_version_type()
    {
        foreach (var topic in Topics.All) TopicName().IsMatch(topic).ShouldBeTrue($"{topic}: ожидается <домен>__v<версия>__<тип>");
    }

    [Fact]
    public void Dead_letter_topic_is_the_source_topic_with_dlq_suffix()
    {
        foreach (var topic in Topics.All) Topics.DeadLetter(topic).ShouldBe(topic + "__dlq");
    }

    [Fact]
    public void Consumer_group_is_reader_domain_topic_domain_type()
    {
        Topics.ConsumerGroup("payment", Topics.BankOperationResult).ShouldBe("payment__bank__operation-result");
        foreach (var topic in Topics.All) ConsumerGroupName().IsMatch(Topics.ConsumerGroup("reader", topic)).ShouldBeTrue(topic);
        Should.Throw<ArgumentException>(() => Topics.ConsumerGroup("payment", "bank.command"));
    }

    [Fact]
    public void Every_topic_and_its_dead_letter_topic_are_declared_and_nothing_else()
    {
        var expected = Topics.All.Concat(Topics.All.Select(Topics.DeadLetter)).Order();
        TopicDeclaration.All.Select(t => t.Name).Order().ShouldBe(expected, "kafka-topics/ ↔ Topics");
    }

    [Fact]
    public void Retention_follows_the_topic_type()
    {
        // команды и ответы переживают любой простой читателя, недоставленные ждут ручного разбора
        foreach (var topic in TopicDeclaration.All)
        {
            topic.Configs["cleanup.policy"].ShouldBe("delete", topic.Name);
            var retention = TimeSpan.FromMilliseconds(long.Parse(topic.Configs["retention.ms"]));
            retention.ShouldBe(topic.Name.EndsWith("__dlq") ? 30 * Day : 7 * Day, topic.Name);
        }
    }

    [Fact]
    public void Every_topic_declares_how_many_replicas_must_confirm_a_write()
    {
        foreach (var topic in TopicDeclaration.All)
        {
            var minInSync = int.Parse(topic.Configs["min.insync.replicas"]);
            minInSync.ShouldBeInRange(1, (int)topic.ReplicationFactor, topic.Name);
        }
    }

    [Fact]
    public void Message_contracts_are_immutable_records()
    {
        var contracts = typeof(Topics).Assembly.GetExportedTypes()
            .Where(t => t.Name.EndsWith("Command") || t.Name.EndsWith("Result")).ToList();
        contracts.ShouldNotBeEmpty();
        foreach (var contract in contracts)
        {
            contract.IsSealed.ShouldBeTrue(contract.Name);
            contract.GetMethod("<Clone>$").ShouldNotBeNull($"{contract.Name} — не record");
            contract.GetProperties().Where(p => p.SetMethod?.ReturnParameter.GetRequiredCustomModifiers()
                    .All(m => m.FullName != "System.Runtime.CompilerServices.IsExternalInit") == true)
                .ShouldBeEmpty($"{contract.Name}: изменяемые свойства");
        }
    }
}
