using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace Telemetry;

public sealed class MeasurementWorker(MessagingOptions settings, ISchemaRegistryClient registry) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => Consume(stoppingToken), stoppingToken);

    private void Consume(CancellationToken token)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers, GroupId = settings.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false,
            EnableAutoOffsetStore = false, SessionTimeoutMs = 10000
        };
        using var consumer = new ConsumerBuilder<string, Measurement>(config)
            .SetValueDeserializer(new AvroDeserializer<Measurement>(registry).AsSyncOverAsync()).Build();
        consumer.Subscribe(settings.Topic);
        try
        {
            while (!token.IsCancellationRequested)
            {
                var record = consumer.Consume(token);
                var measurement = record.Message.Value;
                Console.WriteLine($"READ group={settings.GroupId} sensor={measurement.SensorId} value={measurement.Value} unit={measurement.Unit} partition={record.Partition.Value} offset={record.Offset.Value}");
                consumer.Commit(record);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        finally { consumer.Close(); }
    }
}
