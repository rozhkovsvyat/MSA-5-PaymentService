using ArchUnitNET.Fluent.Slices;
using ArchUnitNET.xUnitV3;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;
using static PaymentService.Tests.ServiceArchitecture;

namespace PaymentService.Tests;

/// <summary>
/// Fitness-функция <c>NoDependencyCycles</c>: модули Payment Service — Process, Payments, FraudCheck, Data — не образуют
/// циклов, а общая библиотека обмена не зависит ни от одного сервиса. Цикл склеивает модули: их уже не изменить
/// и не вынести по отдельности.
/// </summary>
public sealed class NoDependencyCycles
{
    [Fact]
    public void Payment_service_modules_are_free_of_cycles() =>
        SliceRuleDefinition.Slices().Matching("PaymentService.(*)").Should().BeFreeOfCycles().Check(Services);

    [Fact]
    public void Every_payment_service_type_belongs_to_a_module() =>
        Types().That().ResideInAssembly(PaymentServiceAssembly).And().AreNotNested()
            .And().DoNotHaveFullName("Program").And().DoNotHaveFullName("CompactLogFormatter")
            .Should().ResideInNamespaceMatching(@"^PaymentService\.(Process|Payments|FraudCheck|Data)$")
            .Because("тип вне модуля выпадает из проверки циклов")
            .Check(Services);

    [Fact]
    public void Messaging_library_does_not_depend_on_any_service()
    {
        foreach (var service in ServiceAssemblies)
            Types().That().ResideInAssembly(MessagingLibrary)
                .Should().NotDependOnAny(Types().That().ResideInAssembly(service).As(service.GetName().Name))
                .Check(Services);
    }
}
