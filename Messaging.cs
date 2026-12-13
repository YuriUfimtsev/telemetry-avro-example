using Avro.Generic;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace Telemetry;

public sealed class MessagingOptions
{
    public bool Enabled { get; init; }
    public string BootstrapServers { get; init; } = "";
    public string RegistryUrl { get; init; } = "";
    public string Topic { get; init; } = "";
    public string GroupId { get; init; } = "";
    public string Subject => Topic + "-value";
}

public static class Messaging
{
    public static void Register(IHostApplicationBuilder host)
    {
        var settings = host.Configuration.GetRequiredSection("Messaging").Get<MessagingOptions>()
            ?? throw new InvalidOperationException("Missing Messaging settings");
        host.Services.AddSingleton(settings);
        if (!settings.Enabled) return;
        host.Services.AddSingleton<ISchemaRegistryClient>(_ =>
            new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = settings.RegistryUrl }));
        host.Services.AddHostedService<TopicSetup>();
    }

    public static IProducer<string, GenericRecord> Producer(IServiceProvider services)
    {
        var settings = services.GetRequiredService<MessagingOptions>();
        var registry = services.GetRequiredService<ISchemaRegistryClient>();
        return new ProducerBuilder<string, GenericRecord>(new ProducerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            EnableIdempotence = true, Acks = Acks.All, MessageTimeoutMs = 10000
        }).SetValueSerializer(new AvroSerializer<GenericRecord>(registry)).Build();
    }
}

public sealed class TopicSetup(MessagingOptions options) : IHostedService
{
    public async Task StartAsync(CancellationToken token)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig
            { BootstrapServers = options.BootstrapServers }).Build();
        try
        {
            await admin.CreateTopicsAsync([new TopicSpecification
            {
                Name = options.Topic, NumPartitions = 2, ReplicationFactor = 1
            }], new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(15) }).WaitAsync(token);
        }
        catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists)) { }
    }
    public Task StopAsync(CancellationToken token) => Task.CompletedTask;
}
