using System.Reflection;
using ArchUnitNET.xUnitV3;
using Messaging;
using PaymentService.Process;
using Shouldly;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;
using static PaymentService.Tests.ServiceArchitecture;

namespace PaymentService.Tests;

/// <summary>
/// Fitness-функция <c>StepHandlerConventions</c>: код связан со схемой процесса только атрибутами на методах классов
/// <c>*Steps</c> модуля Process. <c>[JobType]</c> — обработчик задачи: <c>(JobContext, CancellationToken) → Task&lt;StepResult&gt;</c>.
/// <c>[BankResult]</c> — продолжение той же задачи, когда пришёл результат банка: <c>(JobContext, BankOperationResult,
/// CancellationToken) → Task&lt;StepResult&gt;</c>. Совпадение типов задач со схемой проверяет <c>BpmnSagaRules</c>.
/// </summary>
public sealed class StepHandlerConventions
{
    private static readonly MethodInfo[] AllMethods =
        [.. PaymentServiceAssembly.GetTypes().SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))];

    private static readonly MethodInfo[] JobHandlers = [.. AllMethods.Where(m => m.GetCustomAttribute<JobTypeAttribute>() is not null)];

    private static readonly MethodInfo[] ResultHandlers = [.. AllMethods.Where(m => m.GetCustomAttribute<BankResultAttribute>() is not null)];

    [Fact]
    public void Step_classes_live_only_in_the_process_module() =>
        Classes().That().HaveNameEndingWith("Steps").And().ResideInAssembly(PaymentServiceAssembly)
            .Should().ResideInNamespace("PaymentService.Process").AndShould().BeSealed()
            .Check(Services);

    [Fact]
    public void Job_handlers_are_public_methods_of_step_classes_with_the_handler_signature() =>
        CheckHandlers(JobHandlers, [typeof(JobContext), typeof(CancellationToken)]);

    [Fact]
    public void Bank_result_handlers_are_public_methods_of_step_classes_with_the_result_signature() =>
        CheckHandlers(ResultHandlers, [typeof(JobContext), typeof(BankOperationResult), typeof(CancellationToken)]);

    [Fact]
    public void Every_public_method_of_a_step_class_is_a_handler()
    {
        foreach (var steps in PaymentServiceAssembly.GetTypes().Where(t => t.Name.EndsWith("Steps")))
            steps.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
                .Where(m => m.GetCustomAttribute<JobTypeAttribute>() is null == m.GetCustomAttribute<BankResultAttribute>() is null)
                .Select(m => m.Name).ShouldBeEmpty($"{steps.Name}: публичный метод должен иметь ровно один из атрибутов [JobType], [BankResult]");
    }

    [Fact]
    public void Each_job_type_has_one_handler_and_at_most_one_bank_result_handler_in_the_same_class()
    {
        JobHandlers.GroupBy(m => m.GetCustomAttribute<JobTypeAttribute>()!.Type).Where(g => g.Count() > 1).Select(g => g.Key)
            .ShouldBeEmpty("у типа задачи два обработчика");
        ResultHandlers.GroupBy(m => m.GetCustomAttribute<BankResultAttribute>()!.JobType).Where(g => g.Count() > 1).Select(g => g.Key)
            .ShouldBeEmpty("у типа задачи два обработчика результата банка");
        foreach (var result in ResultHandlers)
        {
            var type = result.GetCustomAttribute<BankResultAttribute>()!.JobType;
            JobHandlers.Where(m => m.GetCustomAttribute<JobTypeAttribute>()!.Type == type).Select(m => m.DeclaringType)
                .ShouldBe([result.DeclaringType], $"результат банка для {type} продолжает задачу, которую обрабатывает тот же класс");
        }
    }

    private static void CheckHandlers(MethodInfo[] handlers, Type[] parameters)
    {
        handlers.ShouldNotBeEmpty();
        foreach (var handler in handlers)
        {
            var where = $"{handler.DeclaringType!.Name}.{handler.Name}";
            handler.DeclaringType.Namespace.ShouldBe("PaymentService.Process", where);
            handler.DeclaringType.Name.ShouldEndWith("Steps", Case.Sensitive, where);
            handler.IsPublic.ShouldBeTrue(where);
            handler.ReturnType.ShouldBe(typeof(Task<StepResult>), where);
            handler.GetParameters().Select(p => p.ParameterType).ShouldBe(parameters, where);
        }
    }
}
