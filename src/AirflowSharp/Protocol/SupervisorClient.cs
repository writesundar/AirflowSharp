using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

namespace AirflowSharp.Protocol;

/// <summary>
/// Exception raised when the Airflow supervisor responds with an ErrorResponse frame.
/// </summary>
public sealed class AirflowRuntimeException : Exception
{
    public string ErrorType { get; }
    public IReadOnlyDictionary<string, object?>? Detail { get; }

    public AirflowRuntimeException(string errorType, IReadOnlyDictionary<string, object?>? detail)
        : base($"Airflow supervisor error [{errorType}]: {FormatDetail(detail)}")
    {
        ErrorType = errorType;
        Detail = detail;
    }

    private static string FormatDetail(IReadOnlyDictionary<string, object?>? detail)
    {
        if (detail is null || detail.Count == 0) return "(no details)";
        return string.Join(", ", detail.Select(kv => $"{kv.Key}={kv.Value}"));
    }
}

/// <summary>
/// Length-prefixed MessagePack TCP client speaking Apache Airflow 3.4+'s supervisor protocol
/// (<c>--comm=host:port</c>).
/// </summary>
public sealed class SupervisorClient : IDisposable
{
    private readonly NetworkStream _stream;
    private readonly object _lock = new();
    private int _nextRequestId = 1;

    public SupervisorClient(Socket socket)
    {
        _stream = new NetworkStream(socket, ownsSocket: true);
    }

    public static SupervisorClient Connect(string hostPort)
    {
        var (host, port) = ParseHostPort(hostPort);
        var ip = IPAddress.Parse(host);
        var socket = new Socket(ip.AddressFamily, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        socket.Connect(ip, port);
        return new SupervisorClient(socket);
    }

    public static (string Host, int Port) ParseHostPort(string hostPort)
    {
        int colon = hostPort.LastIndexOf(':');
        if (colon <= 0 || colon == hostPort.Length - 1)
            throw new ArgumentException($"Invalid host:port address: '{hostPort}'", nameof(hostPort));

        string host = hostPort[..colon].Trim('[', ']');
        int port = int.Parse(hostPort[(colon + 1)..]);
        return (host, port);
    }

    public Dictionary<string, object?> ReadInitialMessage()
    {
        lock (_lock)
        {
            var (id, body, error) = ReadResponseFrame();
            if (error is not null) throw CreateRuntimeException(error);
            if (body is null) throw new InvalidDataException($"Expected initial message body in frame {id}, got null.");
            return body;
        }
    }

    public StartupDetails ReadStartupDetails() => StartupDetails.FromMap(ReadInitialMessage());

    public Dictionary<string, object?>? SendRequest(Dictionary<string, object?> body)
    {
        lock (_lock)
        {
            int reqId = _nextRequestId++;
            var frame = new List<object?> { reqId, body };
            byte[] payload = MsgPackCodec.Encode(frame);

            Span<byte> header = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(header, (uint)payload.Length);
            _stream.Write(header);
            _stream.Write(payload);
            _stream.Flush();

            var (_, respBody, respError) = ReadResponseFrame();
            if (respError is not null) throw CreateRuntimeException(respError);
            return respBody;
        }
    }

    private (int Id, Dictionary<string, object?>? Body, Dictionary<string, object?>? Error) ReadResponseFrame()
    {
        byte[] lenBuf = new byte[4];
        ReadExactly(lenBuf);
        uint length = BinaryPrimitives.ReadUInt32BigEndian(lenBuf);
        if (length > 64 * 1024 * 1024)
            throw new InvalidDataException($"Frame length {length} exceeds maximum allowed size.");

        byte[] payload = new byte[length];
        ReadExactly(payload);

        var decoded = MsgPackCodec.Decode(payload);
        if (decoded is not List<object?> arr || arr.Count == 0)
            throw new InvalidDataException($"Expected MsgPack array for _ResponseFrame, got {decoded?.GetType().Name ?? "null"}.");

        int id = Convert.ToInt32(arr[0]);
        var body = arr.Count > 1 ? arr[1] as Dictionary<string, object?> : null;
        var error = arr.Count > 2 ? arr[2] as Dictionary<string, object?> : null;
        return (id, body, error);
    }

    private void ReadExactly(byte[] buffer)
    {
        int offset = 0;
        while (offset < buffer.Length)
        {
            int n = _stream.Read(buffer, offset, buffer.Length - offset);
            if (n == 0)
                throw new EndOfStreamException($"Supervisor socket closed after reading {offset}/{buffer.Length} bytes.");
            offset += n;
        }
    }

    private static AirflowRuntimeException CreateRuntimeException(Dictionary<string, object?> error)
    {
        string errType = error.TryGetValue("error", out var e) && e is not null ? e.ToString()! : "GENERIC_ERROR";
        var detail = error.TryGetValue("detail", out var d) ? d as Dictionary<string, object?> : null;
        return new AirflowRuntimeException(errType, detail);
    }

    public void Dispose() => _stream.Dispose();
}
