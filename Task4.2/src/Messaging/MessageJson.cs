using System.Text.Json;

namespace Messaging;

public static class MessageJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);

    // при чтении все обязательные поля контракта должны быть на месте и не null
    private static readonly JsonSerializerOptions Strict = new(JsonSerializerDefaults.Web)
    {
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
    };

    /// <summary>Разбирает сообщение по контракту.</summary>
    /// <exception cref="UnreadableMessageException">Сообщение не по контракту.</exception>
    public static T Read<T>(string? value) where T : class
    {
        try
        {
            return JsonSerializer.Deserialize<T>(value ?? "", Strict) ?? throw new UnreadableMessageException("пустое сообщение");
        }
        catch (JsonException e)
        {
            throw new UnreadableMessageException(e.Message);
        }
    }
}

/// <summary>
/// Сообщение не по контракту: повтор его не исправит. Слушатель откладывает такое сообщение в топик недоставленных.
/// </summary>
public sealed class UnreadableMessageException(string reason) : Exception(reason);
