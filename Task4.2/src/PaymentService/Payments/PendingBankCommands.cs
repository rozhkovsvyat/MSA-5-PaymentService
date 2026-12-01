using Npgsql;
using NpgsqlTypes;

namespace PaymentService.Payments;

/// <param name="Operation">Операция банка; <c>null</c> — отметка «ответ потерян» без команды.</param>
/// <param name="JobKey">Задача процесса, которую завершит результат команды.</param>
public sealed record PendingBankCommand(
    string CorrelationId, string PaymentId, string? Operation, string? IdempotencyKey, string JobType, long JobKey, int Retries,
    string Variables, string Headers);

/// <summary>Команды банку без результата: связывают результат из Kafka с задачей процесса.</summary>
public sealed class PendingBankCommands(NpgsqlDataSource db)
{
    private const string Columns = "correlation_id, payment_id, operation, idempotency_key, job_type, job_key, retries, variables::text, headers::text";

    public async Task AddAsync(PendingBankCommand command, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            insert into pending_bank_command (correlation_id, payment_id, operation, idempotency_key, job_type, job_key, retries, variables, headers)
            values (@id, @payment, @operation, @key, @type, @job, @retries, @variables, @headers)
            """);
        cmd.Parameters.AddWithValue("id", command.CorrelationId);
        cmd.Parameters.AddWithValue("payment", command.PaymentId);
        cmd.Parameters.AddWithValue("operation", (object?)command.Operation ?? DBNull.Value);
        cmd.Parameters.AddWithValue("key", (object?)command.IdempotencyKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("type", command.JobType);
        cmd.Parameters.AddWithValue("job", command.JobKey);
        cmd.Parameters.AddWithValue("retries", command.Retries);
        cmd.Parameters.Add(new NpgsqlParameter("variables", NpgsqlDbType.Jsonb) { Value = command.Variables });
        cmd.Parameters.Add(new NpgsqlParameter("headers", NpgsqlDbType.Jsonb) { Value = command.Headers });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Команда, которую ждёт результат, без изъятия: чтобы сверить результат с ней.</summary>
    public async Task<PendingBankCommand?> FindAsync(string correlationId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand($"select {Columns} from pending_bank_command where correlation_id = @id");
        cmd.Parameters.AddWithValue("id", correlationId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? Read(r) : null;
    }

    /// <summary>Забирает команду по результату. <c>null</c> — результат уже обработан или задача ушла дальше без него.</summary>
    public async Task<PendingBankCommand?> TakeAsync(string correlationId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand($"delete from pending_bank_command where correlation_id = @id returning {Columns}");
        cmd.Parameters.AddWithValue("id", correlationId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? Read(r) : null;
    }

    /// <returns><c>true</c>, если у задачи была команда без результата: задачу выдали снова, ответ потерян.</returns>
    public async Task<bool> DropForJobAsync(long jobKey, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("delete from pending_bank_command where job_key = @job");
        cmd.Parameters.AddWithValue("job", jobKey);
        return await cmd.ExecuteNonQueryAsync(ct) > 0;
    }

    public async Task RemoveAsync(string correlationId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("delete from pending_bank_command where correlation_id = @id");
        cmd.Parameters.AddWithValue("id", correlationId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static PendingBankCommand Read(NpgsqlDataReader r) => new(
        r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2), r.IsDBNull(3) ? null : r.GetString(3),
        r.GetString(4), r.GetInt64(5), r.GetInt32(6), r.GetString(7), r.GetString(8));
}
