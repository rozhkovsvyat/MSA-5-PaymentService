using System.Text.Json;
using Messaging;
using Zeebe.Client.Api.Responses;

namespace PaymentService.Process;

/// <summary>Обработчик задачи процесса с типом из zeebe:taskDefinition.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class JobTypeAttribute(string type) : Attribute
{
    public string Type { get; } = type;
}

/// <summary>Продолжение задачи, которая ждёт результат операции банка: вызывается, когда результат пришёл.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class BankResultAttribute(string jobType) : Attribute
{
    public string JobType { get; } = jobType;
}

/// <summary>Итог обработчика: что сообщить Zeebe о задаче.</summary>
public abstract record StepResult
{
    public sealed record Done(object? Variables = null) : StepResult;

    public sealed record BpmnError(string Code, string Message, object? Variables = null) : StepResult;

    /// <summary>Технический сбой: Zeebe повторит задачу после растущей паузы, когда попытки кончатся — инцидент.</summary>
    public sealed record Retry(string Reason) : StepResult;

    /// <summary>Итога ещё нет: спросить снова после паузы, попытка не расходуется.</summary>
    public sealed record RetryLater(string Reason, TimeSpan Pause) : StepResult;

    /// <summary>Повтор не поможет: сразу инцидент в Operate.</summary>
    public sealed record Incident(string Reason) : StepResult;

    /// <summary>Команда отправлена, задача остаётся за обработчиком: её завершит результат команды.</summary>
    public sealed record Deferred : StepResult;
}

/// <summary>Видит каждую задачу до обработчика.</summary>
public interface IJobObserver
{
    void Observe(JobContext job);
}

/// <summary>Задача процесса: тип, ключ, переменные и заголовки.</summary>
public sealed class JobContext(string type, long key, long processInstanceKey, int retries, string variablesJson, string headersJson)
{
    public static readonly JsonSerializerOptions Json = MessageJson.Options;

    private readonly JsonElement variables = JsonDocument.Parse(variablesJson).RootElement;
    private readonly JsonElement headers = JsonDocument.Parse(headersJson).RootElement;

    public static JobContext From(IJob job) =>
        new(job.Type, job.Key, job.ProcessInstanceKey, job.Retries, job.Variables, string.IsNullOrEmpty(job.CustomHeaders) ? "{}" : job.CustomHeaders);

    public string Step => type;

    public long Key => key;

    public long ProcessInstanceKey => processInstanceKey;

    public int Retries => retries;

    public string VariablesJson => variablesJson;

    public string HeadersJson => headersJson;

    public string PaymentId => String("paymentId") ?? throw new InvalidOperationException("в задаче нет paymentId");

    public string? String(string name) =>
        variables.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    public bool Flag(string name) => variables.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.True;

    public T? Get<T>(string name) =>
        variables.TryGetProperty(name, out var v) && v.ValueKind != JsonValueKind.Null ? v.Deserialize<T>(Json) : default;

    /// <summary>Длительность ISO 8601 из переменной, если она задана.</summary>
    public TimeSpan? Duration(string name) => String(name) is { } value ? System.Xml.XmlConvert.ToTimeSpan(value) : null;

    public string? Header(string name) =>
        headers.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
}
