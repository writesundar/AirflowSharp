using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace AirflowSharp.Protocol;

/// <summary>
/// Sends newline-delimited structured JSON logs over Airflow's <c>--logs=host:port</c> TCP socket.
/// </summary>
public sealed class SupervisorLogger : IDisposable
{
    private readonly Stream _stream;
    private readonly object _lock = new();
    private readonly string _loggerName;

    public SupervisorLogger(Stream stream, string loggerName = "task.csharp")
    {
        _stream = stream;
        _loggerName = loggerName;
    }

    public static SupervisorLogger Connect(string hostPort, string loggerName = "task.csharp")
    {
        var (host, port) = SupervisorClient.ParseHostPort(hostPort);
        var ip = IPAddress.Parse(host);
        var socket = new Socket(ip.AddressFamily, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        socket.Connect(ip, port);
        return new SupervisorLogger(new NetworkStream(socket, ownsSocket: true), loggerName);
    }

    public void Debug(string message, IReadOnlyDictionary<string, object?>? fields = null) => Log("debug", message, fields);
    public void Info(string message, IReadOnlyDictionary<string, object?>? fields = null) => Log("info", message, fields);
    public void Warning(string message, IReadOnlyDictionary<string, object?>? fields = null) => Log("warning", message, fields);
    public void Error(string message, Exception? ex = null, IReadOnlyDictionary<string, object?>? fields = null)
    {
        if (ex is not null)
        {
            var merged = fields is null
                ? new Dictionary<string, object?>()
                : new Dictionary<string, object?>(fields);
            merged["error_type"] = ex.GetType().FullName;
            merged["error_message"] = ex.Message;
            merged["stack_trace"] = ex.StackTrace;
            Log("error", message, merged);
        }
        else
        {
            Log("error", message, fields);
        }
    }

    public void Log(string level, string message, IReadOnlyDictionary<string, object?>? fields = null)
    {
        using var ms = new MemoryStream(256);
        using (var writer = new Utf8JsonWriter(ms))
        {
            writer.WriteStartObject();
            writer.WriteString("timestamp", DateTimeOffset.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ"));
            writer.WriteString("level", level.ToLowerInvariant());
            writer.WriteString("event", message);
            writer.WriteString("logger", _loggerName);
            if (fields is not null)
            {
                foreach (var kv in fields)
                {
                    if (kv.Key is "timestamp" or "level" or "event" or "logger") continue;
                    writer.WritePropertyName(kv.Key);
                    WriteJsonValue(writer, kv.Value);
                }
            }
            writer.WriteEndObject();
        }
        ms.WriteByte((byte)'\n');

        lock (_lock)
        {
            ms.Position = 0;
            ms.CopyTo(_stream);
            _stream.Flush();
        }
    }

    internal static void WriteJsonValue(Utf8JsonWriter writer, object? value)
    {
        switch (value)
        {
            case null: writer.WriteNullValue(); break;
            case string s: writer.WriteStringValue(s); break;
            case bool b: writer.WriteBooleanValue(b); break;
            case int i: writer.WriteNumberValue(i); break;
            case long l: writer.WriteNumberValue(l); break;
            case ulong ul: writer.WriteNumberValue(ul); break;
            case double d: writer.WriteNumberValue(d); break;
            case float f: writer.WriteNumberValue(f); break;
            case decimal dec: writer.WriteNumberValue(dec); break;
            case DateTimeOffset dto: writer.WriteStringValue(dto.ToUniversalTime().ToString("O")); break;
            case DateTime dt: writer.WriteStringValue(dt.ToUniversalTime().ToString("O")); break;
            case IReadOnlyDictionary<string, object?> dict:
                writer.WriteStartObject();
                foreach (var kv in dict) { writer.WritePropertyName(kv.Key); WriteJsonValue(writer, kv.Value); }
                writer.WriteEndObject();
                break;
            case IEnumerable<object?> list:
                writer.WriteStartArray();
                foreach (var item in list) WriteJsonValue(writer, item);
                writer.WriteEndArray();
                break;
            default: writer.WriteStringValue(value.ToString()); break;
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _stream.Flush();
            _stream.Dispose();
        }
    }
}
