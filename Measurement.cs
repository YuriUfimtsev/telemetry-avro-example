using Avro;
using Avro.Specific;

namespace Telemetry;

public sealed class Measurement : ISpecificRecord
{
    public static readonly Schema _SCHEMA = SchemaFiles.Parse("v2");
    public Schema Schema => _SCHEMA;
    public string SensorId { get; set; } = "";
    public double Value { get; set; }
    public string Unit { get; set; } = "";

    public object Get(int field) => field switch
    {
        0 => SensorId,
        1 => Value,
        2 => Unit,
        _ => throw new AvroRuntimeException($"Unknown field index {field}")
    };

    public void Put(int field, object value)
    {
        switch (field)
        {
            case 0: SensorId = (string)value; break;
            case 1: Value = (double)value; break;
            case 2: Unit = (string)value; break;
            default: throw new AvroRuntimeException($"Unknown field index {field}");
        }
    }
}

public static class SchemaFiles
{
    public static string Read(string version) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "schemas", version + ".avsc"));
    public static RecordSchema Parse(string version) => (RecordSchema)Schema.Parse(Read(version));
}
