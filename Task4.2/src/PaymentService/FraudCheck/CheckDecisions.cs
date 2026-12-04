using Npgsql;

namespace PaymentService.FraudCheck;

/// <summary>
/// Решения проверок, полученные от FraudCheck Service. Запрет окончателен и не перезаписывается; «ручная проверка»
/// не перезаписывает уже известное решение, например решение оператора.
/// </summary>
public sealed class CheckDecisions(NpgsqlDataSource db)
{
    public const string Fraud = "FRAUD";
    public const string External = "EXTERNAL";

    public async Task SaveAsync(string paymentId, string check, string decision, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            insert into check_decision (payment_id, check_name, decision) values (@payment, @check, @decision)
            on conflict (payment_id, check_name) do update set decision = excluded.decision, received_at = now()
            where check_decision.decision <> 'DENY' and excluded.decision <> 'MANUAL'
            """);
        cmd.Parameters.AddWithValue("payment", paymentId);
        cmd.Parameters.AddWithValue("check", check);
        cmd.Parameters.AddWithValue("decision", decision);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <returns>Решения по платежу: имя проверки → решение.</returns>
    public async Task<IReadOnlyDictionary<string, string>> GetAsync(string paymentId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("select check_name, decision from check_decision where payment_id = @payment");
        cmd.Parameters.AddWithValue("payment", paymentId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var decisions = new Dictionary<string, string>();
        while (await r.ReadAsync(ct)) decisions[r.GetString(0)] = r.GetString(1);
        return decisions;
    }
}
