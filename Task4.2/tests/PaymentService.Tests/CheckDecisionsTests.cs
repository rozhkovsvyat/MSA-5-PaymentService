using PaymentService.FraudCheck;
using PaymentService.Payments;
using Shouldly;
using Xunit;

namespace PaymentService.Tests;

/// <summary>Решения проверок на настоящей PostgreSQL: что может перезаписать сохранённое решение, а что нет.</summary>
public sealed class CheckDecisionsTests(Postgres postgres) : IClassFixture<Postgres>
{
    [Fact]
    public async Task Late_manual_review_answer_does_not_overwrite_the_operator_decision()
    {
        var (decisions, id) = await NewPaymentAsync();
        await decisions.SaveAsync(id, CheckDecisions.Fraud, "MANUAL", Ct);
        await decisions.SaveAsync(id, CheckDecisions.Fraud, "ALLOW", Ct); // решение оператора

        await decisions.SaveAsync(id, CheckDecisions.Fraud, "MANUAL", Ct); // повтор ответа антифрода из Kafka

        (await decisions.GetAsync(id, Ct))[CheckDecisions.Fraud].ShouldBe("ALLOW");
    }

    [Fact]
    public async Task Deny_is_final()
    {
        var (decisions, id) = await NewPaymentAsync();
        await decisions.SaveAsync(id, CheckDecisions.External, "DENY", Ct);

        await decisions.SaveAsync(id, CheckDecisions.External, "ALLOW", Ct);

        (await decisions.GetAsync(id, Ct))[CheckDecisions.External].ShouldBe("DENY");
    }

    private async Task<(CheckDecisions, string)> NewPaymentAsync()
    {
        var db = await postgres.NewDatabaseAsync();
        var id = Guid.NewGuid().ToString();
        await new PaymentStore(db).InsertAsync(new NewPayment(id, "client-1", "seller-1", 100m, "RUB", DateTimeOffset.UtcNow), Ct);
        return (new CheckDecisions(db), id);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;
}
