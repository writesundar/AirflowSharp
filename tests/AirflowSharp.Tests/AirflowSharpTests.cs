using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using AirflowSharp;
using AirflowSharp.Protocol;
using Xunit;

namespace AirflowSharp.Tests;

public sealed class AirflowSharpTests
{
    [Fact]
    public void MsgPackCodec_RoundTrips_PrimitivesCollectionsAndNulls()
    {
        var input = new Dictionary<string, object?>
        {
            ["str"] = "hello airflow",
            ["pos"] = 42L,
            ["neg"] = -123456L,
            ["big"] = 9_000_000_000L,
            ["flt"] = 3.14159,
            ["ok"] = true,
            ["no"] = false,
            ["nil"] = null,
            ["arr"] = new List<object?> { 1L, "two", 3.5, null },
            ["nested"] = new Dictionary<string, object?> { ["k"] = "v" },
        };

        byte[] encoded = MsgPackCodec.Encode(input);
        var decoded = Assert.IsType<Dictionary<string, object?>>(MsgPackCodec.Decode(encoded));

        Assert.Equal("hello airflow", decoded["str"]);
        Assert.Equal(42L, decoded["pos"]);
        Assert.Equal(-123456L, decoded["neg"]);
        Assert.Equal(9_000_000_000L, decoded["big"]);
        Assert.Equal(3.14159, (double)decoded["flt"]!, 5);
        Assert.Equal(true, decoded["ok"]);
        Assert.Equal(false, decoded["no"]);
        Assert.Null(decoded["nil"]);
    }

    [Fact]
    public void MsgPackCodec_Decodes_TimestampExtFormat()
    {
        byte[] fixext4 = new byte[6];
        fixext4[0] = 0xd6;
        fixext4[1] = unchecked((byte)(sbyte)-1);
        BinaryPrimitives.WriteUInt32BigEndian(fixext4.AsSpan(2), 1700000000u);

        var dt = Assert.IsType<DateTimeOffset>(MsgPackCodec.Decode(fixext4));
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1700000000), dt);
    }

    [Fact]
    public async Task AirflowTaskRunner_ExecutesStubTask_OverMockSupervisorSockets()
    {
        using var commListener = new TcpListener(IPAddress.Loopback, 0);
        using var logsListener = new TcpListener(IPAddress.Loopback, 0);
        commListener.Start();
        logsListener.Start();

        int commPort = ((IPEndPoint)commListener.LocalEndpoint).Port;
        int logsPort = ((IPEndPoint)logsListener.LocalEndpoint).Port;

        var receivedRequests = new List<Dictionary<string, object?>>();
        var receivedLogs = new List<string>();

        var serverTask = Task.Run(async () =>
        {
            using var commClient = await commListener.AcceptTcpClientAsync();
            using var logsClient = await logsListener.AcceptTcpClientAsync();
            using var commStream = commClient.GetStream();
            using var logsReader = new StreamReader(logsClient.GetStream(), Encoding.UTF8);

            var logDrainTask = Task.Run(async () =>
            {
                while (await logsReader.ReadLineAsync() is { } line) receivedLogs.Add(line);
            });

            var startupBody = new Dictionary<string, object?>
            {
                ["type"] = "StartupDetails",
                ["dag_rel_path"] = "csharp_stub_demo.py",
                ["start_date"] = "2026-12-22T20:00:00Z",
                ["sentry_integration"] = "",
                ["ti"] = new Dictionary<string, object?>
                {
                    ["id"] = Guid.NewGuid().ToString(),
                    ["dag_id"] = "csharp_stub_demo",
                    ["task_id"] = "csharp_enrich_order",
                    ["run_id"] = "manual__2026-12-22T20:00:00+00:00",
                    ["try_number"] = 1,
                    ["map_index"] = -1,
                    ["queue"] = "csharp",
                },
                ["ti_context"] = new Dictionary<string, object?>
                {
                    ["dag_run"] = new Dictionary<string, object?>
                    {
                        ["dag_id"] = "csharp_stub_demo",
                        ["run_id"] = "manual__2026-12-22T20:00:00+00:00",
                        ["run_type"] = "manual",
                        ["conf"] = new Dictionary<string, object?>(),
                    },
                    ["max_tries"] = 0,
                    ["should_retry"] = false,
                    ["arg_bindings"] = new List<object?>
                    {
                        new Dictionary<string, object?> { ["name"] = "order", ["kind"] = "xcom", ["task_id"] = "generate_order" },
                        new Dictionary<string, object?> { ["name"] = "tax_rate", ["kind"] = "literal", ["value"] = 0.1, ["from_default"] = false },
                    },
                },
            };
            WriteFrame(commStream, new List<object?> { 0, startupBody });

            while (TryReadFrame(commStream, out var frame))
            {
                int reqId = Convert.ToInt32(frame![0]);
                var body = (Dictionary<string, object?>)frame[1]!;
                receivedRequests.Add(body);

                if (body["type"]!.ToString() == "GetXCom")
                {
                    WriteFrame(commStream, new List<object?>
                    {
                        reqId,
                        new Dictionary<string, object?>
                        {
                            ["type"] = "XComResult",
                            ["key"] = "return_value",
                            ["value"] = new Dictionary<string, object?> { ["order_id"] = "ORD-1", ["subtotal"] = 100.0 },
                        },
                    });
                }
                else
                {
                    WriteFrame(commStream, new List<object?> { reqId });
                }
            }
            await logDrainTask;
        });

        var runner = new AirflowTaskRunner()
            .RegisterTask("csharp_stub_demo", "csharp_enrich_order", ctx =>
            {
                var order = ctx.GetMapArg("order");
                double taxRate = ctx.GetDoubleArg("tax_rate");
                double subtotal = Convert.ToDouble(order["subtotal"]);
                ctx.Log.Info("Computed total", new Dictionary<string, object?> { ["total"] = subtotal * (1 + taxRate) });
                return new Dictionary<string, object?> { ["order_id"] = order["order_id"], ["total"] = Math.Round(subtotal * (1 + taxRate), 2) };
            });

        int exitCode = await runner.RunAsync([$"--comm=127.0.0.1:{commPort}", $"--logs=127.0.0.1:{logsPort}"]);
        await serverTask;

        Assert.Equal(0, exitCode);
        Assert.Equal(3, receivedRequests.Count);
        Assert.Equal("GetXCom", receivedRequests[0]["type"]);
        Assert.Equal("SetXCom", receivedRequests[1]["type"]);
        Assert.Equal("SucceedTask", receivedRequests[2]["type"]);
        Assert.IsType<List<object?>>(receivedRequests[2]["task_outlets"]);
        Assert.IsType<List<object?>>(receivedRequests[2]["outlet_events"]);
        Assert.All(receivedLogs, line =>
        {
            using var doc = JsonDocument.Parse(line);
            Assert.True(doc.RootElement.TryGetProperty("timestamp", out _));
            Assert.True(doc.RootElement.TryGetProperty("level", out _));
            Assert.True(doc.RootElement.TryGetProperty("event", out _));
        });
    }

    [Fact]
    public async Task AirflowTaskRunner_ParsesNativeCSharpDag_OverMockDagProcessorSockets()
    {
        using var commListener = new TcpListener(IPAddress.Loopback, 0);
        using var logsListener = new TcpListener(IPAddress.Loopback, 0);
        commListener.Start();
        logsListener.Start();

        int commPort = ((IPEndPoint)commListener.LocalEndpoint).Port;
        int logsPort = ((IPEndPoint)logsListener.LocalEndpoint).Port;

        Dictionary<string, object?>? receivedResult = null;

        var serverTask = Task.Run(async () =>
        {
            using var commClient = await commListener.AcceptTcpClientAsync();
            using var logsClient = await logsListener.AcceptTcpClientAsync();
            using var commStream = commClient.GetStream();
            using var logsReader = new StreamReader(logsClient.GetStream(), Encoding.UTF8);

            var drain = Task.Run(async () => { while (await logsReader.ReadLineAsync() is not null) { } });

            WriteFrame(commStream, new List<object?>
            {
                0,
                new Dictionary<string, object?>
                {
                    ["type"] = "DagFileParseRequest",
                    ["file"] = "/opt/airflow/csharp-dags/csharp-native-dag-app/csharp-native-dag",
                    ["bundle_path"] = "/opt/airflow/csharp-dags",
                    ["bundle_name"] = "csharp-dags",
                    ["callback_requests"] = new List<object?>(),
                },
            });

            if (TryReadFrame(commStream, out var frame) && frame is not null)
            {
                int reqId = Convert.ToInt32(frame[0]);
                receivedResult = (Dictionary<string, object?>)frame[1]!;
                WriteFrame(commStream, new List<object?> { reqId });
            }
            await drain;
        });

        var runner = new AirflowTaskRunner();
        runner.DefineDag("csharp_pure_dag", dag =>
        {
            dag.Description = "Pure C# test DAG";
            dag.Tags("csharp");
            var t1 = dag.Task("step_one", _ => 42);
            var t2 = dag.Task("step_two", ctx => ctx.GetInt64Arg("val") * 2).WithXComArg("val", t1);
            t1.Then(t2);
        });

        int exitCode = await runner.RunAsync([$"--comm=127.0.0.1:{commPort}", $"--logs=127.0.0.1:{logsPort}"]);
        await serverTask;

        Assert.Equal(0, exitCode);
        Assert.NotNull(receivedResult);
        Assert.Equal("DagFileParsingResult", receivedResult!["type"]);
        var dags = Assert.IsType<List<object?>>(receivedResult["serialized_dags"]);
        Assert.Single(dags);
    }

    [Fact]
    public void AirflowSharpPack_WritesValidAfbndl01FooterAndEmbeddedSource()
    {
        string tempDir = Path.Combine(Path.GetTempPath(), $"airflowsharp-pack-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            string fakeBin = Path.Combine(tempDir, "MyApp");
            string fakeSrc = Path.Combine(tempDir, "Program.cs");
            string outBundle = Path.Combine(tempDir, "my-dag-bundle");

            byte[] binBytes = Encoding.UTF8.GetBytes("FAKE-ELF-BINARY-CONTENT");
            byte[] srcBytes = Encoding.UTF8.GetBytes("using AirflowSharp;\nConsole.WriteLine(\"hi\");\n");
            File.WriteAllBytes(fakeBin, binBytes);
            File.WriteAllBytes(fakeSrc, srcBytes);

            AirflowSharp.Pack.Program.PackBinary(fakeBin, outBundle, ["my_dag"], "2026-12-01", [fakeSrc]);

            byte[] packed = File.ReadAllBytes(outBundle);
            Assert.True(packed.Length > 64);

            ReadOnlySpan<byte> footer = packed.AsSpan(packed.Length - 64);
            uint srcLen = BinaryPrimitives.ReadUInt32LittleEndian(footer[..4]);
            uint metaLen = BinaryPrimitives.ReadUInt32LittleEndian(footer[4..8]);
            uint ver = BinaryPrimitives.ReadUInt32LittleEndian(footer[8..12]);
            byte[] sha = footer[12..44].ToArray();
            string magic = Encoding.ASCII.GetString(footer[56..64]);

            Assert.Equal((uint)srcBytes.Length, srcLen);
            Assert.True(metaLen > 0);
            Assert.Equal(1u, ver);
            Assert.Equal(SHA256.HashData(binBytes), sha);
            Assert.Equal("AFBNDL01", magic);

            string yaml = Encoding.UTF8.GetString(packed.AsSpan(packed.Length - 64 - (int)metaLen, (int)metaLen));
            Assert.Contains("language: csharp", yaml);
            Assert.Contains("my_dag: {}", yaml);
            Assert.Contains("entrypoint_path: \"Program.cs\"", yaml);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    private static void WriteFrame(Stream stream, List<object?> frame)
    {
        byte[] payload = MsgPackCodec.Encode(frame);
        byte[] len = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(len, (uint)payload.Length);
        stream.Write(len);
        stream.Write(payload);
        stream.Flush();
    }

    private static bool TryReadFrame(Stream stream, out List<object?>? frame)
    {
        byte[] lenBuf = new byte[4];
        int read = 0;
        while (read < 4)
        {
            int n = stream.Read(lenBuf, read, 4 - read);
            if (n == 0) { frame = null; return false; }
            read += n;
        }
        int length = checked((int)BinaryPrimitives.ReadUInt32BigEndian(lenBuf));
        byte[] payload = new byte[length];
        int pos = 0;
        while (pos < length)
        {
            int n = stream.Read(payload, pos, length - pos);
            if (n == 0) throw new EndOfStreamException();
            pos += n;
        }
        frame = (List<object?>)MsgPackCodec.Decode(payload)!;
        return true;
    }
}
