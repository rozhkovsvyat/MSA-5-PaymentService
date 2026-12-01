namespace PaymentService.Tests;

/// <summary>Декларация топика из <c>kafka-topics/</c>: имя файла — имя топика, внутри партиции, реплики и настройки.</summary>
public sealed record TopicDeclaration(string Name, int Partitions, short ReplicationFactor, IReadOnlyDictionary<string, string> Configs)
{
    /// <summary>Все декларации стенда, скопированные в каталог тестов при сборке.</summary>
    public static IReadOnlyList<TopicDeclaration> All { get; } =
        [.. Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "kafka-topics"), "*.properties").Order().Select(Read)];

    private static TopicDeclaration Read(string file)
    {
        var settings = File.ReadAllLines(file)
            .Where(line => !line.StartsWith('#') && line.Contains('='))
            .Select(line => line.Split('=', 2))
            .ToDictionary(pair => pair[0].Trim(), pair => pair[1].Trim());
        var partitions = int.Parse(settings["partitions"]);
        var replicas = short.Parse(settings["replication.factor"]);
        settings.Remove("partitions");
        settings.Remove("replication.factor");
        return new(Path.GetFileNameWithoutExtension(file), partitions, replicas, settings);
    }
}
