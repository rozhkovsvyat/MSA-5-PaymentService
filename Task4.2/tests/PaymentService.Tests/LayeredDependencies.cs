using ArchUnitNET.xUnitV3;
using Npgsql;
using PaymentService.Payments;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;
using static PaymentService.Tests.ServiceArchitecture;

namespace PaymentService.Tests;

/// <summary>
/// Fitness-функция <c>LayeredDependencies</c>: в Payment Service зависимости идут сверху вниз — процесс → деньги
/// и решения проверок → хранилище. Денежный код не знает о процессе и брокере, процесс не обращается к базе
/// и двигает деньги только через денежные операции.
/// </summary>
public sealed class LayeredDependencies
{
    [Fact]
    public void Layers_below_the_process_do_not_depend_on_the_process_engine_or_the_broker() =>
        Types().That().ResideInNamespace("PaymentService.Payments").Or().ResideInNamespace("PaymentService.FraudCheck")
            .Or().ResideInNamespace("PaymentService.Data")
            .Should().NotDependOnAny(ProcessEngine).AndShould().NotDependOnAny(ProcessModule)
            .AndShould().NotDependOnAny(KafkaClient).AndShould().NotDependOnAny(KafkaTransport)
            .Check(Services);

    [Fact]
    public void Process_steps_reach_the_database_only_through_the_layer_below() =>
        Types().That().ResideInNamespace("PaymentService.Process")
            .Should().NotDependOnAny(Types().That().ResideInAssembly(typeof(NpgsqlDataSource).Assembly).As("Npgsql"))
            .AndShould().NotDependOnAny(Types().That().ResideInNamespace("PaymentService.Data").As("модуль Data"))
            .Check(Services);

    [Fact]
    public void Process_steps_move_money_only_through_payment_operations() =>
        Types().That().ResideInNamespace("PaymentService.Process")
            .Should().NotDependOnAny(Types().That().Are(typeof(PaymentStore), typeof(RefundStore)).As("PaymentStore и RefundStore"))
            .Check(Services);

    [Fact]
    public void Storage_does_not_depend_on_the_layers_above() =>
        Types().That().Are(typeof(PaymentStore), typeof(RefundStore), typeof(PendingBankCommands))
            .Should().NotDependOnAny(Types().That().Are(typeof(PaymentOperations), typeof(RefundOperations)).As("денежные операции"))
            .AndShould().NotDependOnAny(ProcessModule)
            .Check(Services);
}
