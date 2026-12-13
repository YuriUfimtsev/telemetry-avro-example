using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Telemetry;

var builder = WebApplication.CreateBuilder(args);
var enabled = builder.Configuration.GetValue<bool>("Messaging:Enabled");
var role = builder.Configuration["Role"];
if (string.Equals(role, "Worker", StringComparison.OrdinalIgnoreCase))
{
    if (!enabled) throw new InvalidOperationException("Worker requires Messaging:Enabled=true");
    var worker = Host.CreateApplicationBuilder(args);
    Messaging.Register(worker);
    worker.Services.AddHostedService<MeasurementWorker>();
    await worker.Build().RunAsync();
    return;
}

if (!string.Equals(role, "Api", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Role must be Api or Worker");
Messaging.Register(builder);
if (enabled) builder.Services.AddSingleton(Messaging.Producer);
var app = builder.Build();
app.MapGet("/", (MessagingOptions m) => new { role = "Api", messagingEnabled = m.Enabled, topic = m.Topic });
app.MapPost("/measurements/{version}", async (string version, Reading input, IServiceProvider services,
    MessagingOptions m, CancellationToken token) =>
{
    if (!m.Enabled) return Results.Problem("Messaging:Enabled=false", statusCode: 503);
    if (version is not ("v1" or "v2") || string.IsNullOrWhiteSpace(input.SensorId) ||
        input.Value is null || !double.IsFinite(input.Value.Value) ||
        (version == "v2" && string.IsNullOrWhiteSpace(input.Unit)) ||
        (version == "v1" && input.Unit is not null))
        return Results.BadRequest("Expected sensorId and value. Supply unit only for v2.");
    
    
    var record = new GenericRecord(SchemaFiles.Parse(version));
    record.Add("sensorId", input.SensorId);
    record.Add("value", input.Value.Value);
    if (version == "v2") record.Add("unit", input.Unit!);
    var producer = services.GetRequiredService<IProducer<string, GenericRecord>>();
    try
    {
        var delivery = await producer.ProduceAsync(m.Topic,
            new Message<string, GenericRecord> { Key = input.SensorId, Value = record }, token);
        return Results.Ok(new { topic = m.Topic, partition = delivery.Partition.Value, offset = delivery.Offset.Value, writer = version });
    }
    catch (ProduceException<string, GenericRecord> e)
    {
        return Results.Problem(e.Error.Reason, statusCode: 503);
    }
});
app.MapGet("/schemas/{candidate}/compatibility", async (string candidate, MessagingOptions m, IServiceProvider services) =>
{
    if (!m.Enabled) return Results.Problem("Messaging:Enabled=false", statusCode: 503);
    if (candidate is not ("v2" or "bad")) return Results.BadRequest("Use v2 or bad");
    var registry = services.GetRequiredService<ISchemaRegistryClient>();
    var schema = new Confluent.SchemaRegistry.Schema(SchemaFiles.Read(candidate), SchemaType.Avro);
    try
    {
        await registry.GetLatestSchemaAsync(m.Subject);
        return Results.Ok(new { subject = m.Subject, candidate, compatible = await registry.IsCompatibleAsync(m.Subject, schema) });
    }
    catch (SchemaRegistryException e) when (e.StatusCode == System.Net.HttpStatusCode.NotFound)
    {
        return Results.NotFound("Publish v1 first");
    }
});
await app.RunAsync();

public sealed record Reading(string? SensorId, double? Value, string? Unit);
