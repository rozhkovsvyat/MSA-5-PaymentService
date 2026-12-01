using ArchUnitNET.xUnitV3;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;
using static PaymentService.Tests.ServiceArchitecture;

namespace PaymentService.Tests;

/// <summary>
/// Fitness-функция <c>AdrConformance</c>: решения ADR из задания 3 держатся в коде. Процесс и его обработчики живут
/// только в Payment Service, остальные сервисы о Camunda не знают. Сервисы не вызывают друг друга напрямую
/// и связаны только контрактами сообщений. К банку обращается только сервис интеграции с банком.
/// </summary>
public sealed class AdrConformance
{
    [Fact]
    public void Only_the_payment_service_knows_about_the_process_engine() =>
        Types().That().ResideInAssembly(FraudCheckAssembly).Or().ResideInAssembly(NotificationAssembly)
            .Or().ResideInAssembly(BankIntegrationAssembly).Or().ResideInAssembly(BankStubAssembly).Or().ResideInAssembly(MessagingLibrary)
            .Should().NotDependOnAny(ProcessEngine)
            .Check(Services);

    [Fact]
    public void Payment_service_does_not_call_other_services_directly() =>
        Types().That().ResideInAssembly(PaymentServiceAssembly).Should().NotDependOnAny(Http).Check(Services);

    [Fact]
    public void Only_the_bank_integration_service_calls_the_bank() =>
        Types().That().ResideInAssembly(FraudCheckAssembly).Or().ResideInAssembly(NotificationAssembly)
            .Should().NotDependOnAny(Http)
            .Check(Services);

    [Fact]
    public void Bank_is_an_external_system_outside_the_broker() =>
        Types().That().ResideInAssembly(BankStubAssembly)
            .Should().NotDependOnAny(KafkaClient).AndShould().NotDependOnAny(Types().That().ResideInAssembly(MessagingLibrary).As("Messaging"))
            .Check(Services);

    [Fact]
    public void Services_share_only_message_contracts()
    {
        foreach (var service in ServiceAssemblies)
        foreach (var other in ServiceAssemblies.Where(a => a != service))
            Types().That().ResideInAssembly(service)
                .Should().NotDependOnAny(Types().That().ResideInAssembly(other).As(other.GetName().Name))
                .Check(Services);
    }
}
