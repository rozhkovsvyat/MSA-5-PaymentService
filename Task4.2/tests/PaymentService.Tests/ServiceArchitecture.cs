using Assembly = System.Reflection.Assembly;
using ArchUnitNET.Domain;
using ArchUnitNET.Loader;
using Confluent.Kafka;
using Messaging;
using Npgsql;
using PaymentService.Payments;
using Zeebe.Client;
using static ArchUnitNET.Fluent.ArchRuleDefinition;

namespace PaymentService.Tests;

/// <summary>Сборки сервисов и библиотек, на которых проверяются архитектурные fitness-функции.</summary>
internal static class ServiceArchitecture
{
    public static readonly Assembly PaymentServiceAssembly = typeof(PaymentOperations).Assembly;
    public static readonly Assembly FraudCheckAssembly = typeof(FraudCheckService.Checks.FraudChecks).Assembly;
    public static readonly Assembly NotificationAssembly = Assembly.Load("NotificationService");
    public static readonly Assembly BankIntegrationAssembly = Assembly.Load("BankIntegrationService");
    public static readonly Assembly BankStubAssembly = typeof(Bank.BankStandIn).Assembly;
    public static readonly Assembly MessagingLibrary = typeof(IMessagePublisher).Assembly;

    public static readonly Assembly[] ServiceAssemblies = [PaymentServiceAssembly, FraudCheckAssembly, NotificationAssembly, BankIntegrationAssembly, BankStubAssembly];

    public static readonly Architecture Services = new ArchLoader()
        .LoadAssemblies([.. ServiceAssemblies, MessagingLibrary, typeof(IZeebeClient).Assembly, typeof(IProducer<,>).Assembly,
            typeof(NpgsqlDataSource).Assembly, typeof(HttpClient).Assembly])
        .Build();

    public static readonly IObjectProvider<IType> ProcessEngine =
        Types().That().ResideInAssembly(typeof(IZeebeClient).Assembly).As("Zeebe.Client");

    public static readonly IObjectProvider<IType> KafkaClient =
        Types().That().ResideInAssembly(typeof(IProducer<,>).Assembly).As("Confluent.Kafka");

    public static readonly IObjectProvider<IType> KafkaTransport =
        Types().That().Are(typeof(IMessagePublisher), typeof(KafkaPublisher), typeof(KafkaListener)).As("издатель и слушатель Kafka");

    public static readonly IObjectProvider<IType> Http =
        Types().That().ResideInAssembly(typeof(HttpClient).Assembly).As("System.Net.Http");

    public static readonly IObjectProvider<IType> ProcessModule =
        Types().That().ResideInNamespace("PaymentService.Process").As("модуль Process");
}
