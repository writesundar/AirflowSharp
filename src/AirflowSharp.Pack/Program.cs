using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;

namespace AirflowSharp.Pack;

/// <summary>
/// Pure C# CLI tool (<c>airflowsharp-pack</c>) that publishes a C# AirflowSharp project
/// (or takes a pre-built executable) and packs it with Apache Airflow 3.4+'s 64-byte
/// <c>AFBNDL01</c> bundle trailer and optional embedded C# source files.
/// </summary>
public static class Program
{
    private static readonly byte[] FooterMagic = Encoding.ASCII.GetBytes("AFBNDL01");
    private const uint FooterVersion = 1;
    private const string DefaultSchemaVersion = "2026-12-01";

    public static int Main(string[] args)
    {
        if (args.Length == 0 || args.Contains("--help") || args.Contains("-h"))
        {
            PrintUsage();
            return args.Length == 0 ? 1 : 0;
        }

        string? projectPath = null;
        string? binaryPath = null;
        string? outputPath = null;
        string rid = "linux-x64";
        string schemaVersion = DefaultSchemaVersion;
        bool useAot = false;
        var dagIds = new List<string>();
        var sourcePaths = new List<string>();

        for (int i = 0; i < args.Length; i++)
        {
            string arg = args[i];
            string NextValue()
            {
                if (i + 1 >= args.Length) throw new ArgumentException($"Missing value for option '{arg}'");
                return args[++i];
            }

            switch (arg)
            {
                case "--project" or "-p": projectPath = NextValue(); break;
                case "--binary" or "-b": binaryPath = NextValue(); break;
                case "--output" or "-o": outputPath = NextValue(); break;
                case "--dag-id" or "-d": dagIds.Add(NextValue()); break;
                case "--source" or "-s": sourcePaths.Add(NextValue()); break;
                case "--rid" or "-r": rid = NextValue(); break;
                case "--schema-version": schemaVersion = NextValue(); break;
                case "--aot": useAot = true; break;
                default:
                    Console.Error.WriteLine($"Unknown option: {arg}");
                    PrintUsage();
                    return 2;
            }
        }

        if (string.IsNullOrWhiteSpace(outputPath))
        {
            Console.Error.WriteLine("Error: --output is required.");
            return 2;
        }
        if (dagIds.Count == 0)
        {
            Console.Error.WriteLine("Error: at least one --dag-id is required.");
            return 2;
        }
        if (string.IsNullOrWhiteSpace(projectPath) && string.IsNullOrWhiteSpace(binaryPath))
        {
            projectPath = ".";
        }

        try
        {
            if (!string.IsNullOrWhiteSpace(binaryPath))
            {
                PackBinary(binaryPath, outputPath, dagIds, schemaVersion, sourcePaths);
            }
            else
            {
                BuildAndPackProject(projectPath!, outputPath, rid, useAot, dagIds, schemaVersion, sourcePaths);
            }
            return 0;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"airflowsharp-pack failed: {ex.Message}");
            return 1;
        }
    }

    private static void BuildAndPackProject(
        string projectPath,
        string outputPath,
        string rid,
        bool useAot,
        List<string> dagIds,
        string schemaVersion,
        List<string> sourcePaths)
    {
        string resolvedProject = ResolveProjectFile(projectPath);
        string projectDir = Path.GetDirectoryName(resolvedProject)!;
        string assemblyName = Path.GetFileNameWithoutExtension(resolvedProject);

        if (sourcePaths.Count == 0)
        {
            string defaultProgram = Path.Combine(projectDir, "Program.cs");
            if (File.Exists(defaultProgram))
                sourcePaths.Add(defaultProgram);
        }

        string fullOutput = Path.GetFullPath(outputPath);
        string outDir = Path.GetDirectoryName(fullOutput)!;
        Directory.CreateDirectory(outDir);

        string publishDir = useAot
            ? Path.Combine(Path.GetTempPath(), $"airflowsharp-publish-{Guid.NewGuid():N}")
            : outDir;

        try
        {
            Directory.CreateDirectory(publishDir);
            var publishArgs = new List<string>
            {
                "publish", resolvedProject,
                "-c", "Release",
                "-r", rid,
                "-o", publishDir,
            };

            if (useAot)
            {
                publishArgs.Add("-p:PublishAot=true");
                publishArgs.Add("-p:StripSymbols=true");
            }
            else
            {
                publishArgs.Add("--self-contained");
                publishArgs.Add("true");
                publishArgs.Add("-p:PublishTrimmed=false");
            }

            Console.WriteLine($"Running: dotnet {string.Join(' ', publishArgs)}");
            var psi = new ProcessStartInfo("dotnet")
            {
                UseShellExecute = false,
            };
            foreach (string a in publishArgs) psi.ArgumentList.Add(a);

            using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start dotnet CLI.");
            proc.WaitForExit();
            if (proc.ExitCode != 0)
                throw new InvalidOperationException($"dotnet publish exited with code {proc.ExitCode}.");

            string producedBinary = Path.Combine(publishDir, assemblyName);
            if (!File.Exists(producedBinary) && File.Exists(producedBinary + ".exe"))
                producedBinary += ".exe";

            if (!File.Exists(producedBinary))
                throw new FileNotFoundException($"Expected published binary not found at '{producedBinary}'.");

            PackBinary(producedBinary, fullOutput, dagIds, schemaVersion, sourcePaths);

            if (!useAot && !string.Equals(Path.GetFullPath(producedBinary), fullOutput, StringComparison.OrdinalIgnoreCase))
            {
                File.Delete(producedBinary);
            }
        }
        finally
        {
            if (useAot && Directory.Exists(publishDir))
            {
                try { Directory.Delete(publishDir, recursive: true); } catch { }
            }
        }
    }

    public static void PackBinary(
        string binaryPath,
        string outputPath,
        IReadOnlyList<string> dagIds,
        string schemaVersion,
        IReadOnlyList<string> sourcePaths)
    {
        byte[] binaryBytes = File.ReadAllBytes(binaryPath);
        if (binaryBytes.Length == 0)
            throw new InvalidOperationException($"Binary '{binaryPath}' is empty.");

        using var sourceStream = new MemoryStream();
        var sourceEntries = new List<(string Name, int Offset, int Length, string Sha256)>();

        foreach (string sp in sourcePaths)
        {
            byte[] srcBytes = File.ReadAllBytes(sp);
            int offset = (int)sourceStream.Length;
            sourceStream.Write(srcBytes);
            string hash = Convert.ToHexString(SHA256.HashData(srcBytes)).ToLowerInvariant();
            sourceEntries.Add((Path.GetFileName(sp), offset, srcBytes.Length, hash));
        }

        byte[] sourceRegion = sourceStream.ToArray();
        byte[] metadataBytes = BuildMetadataYaml(dagIds, schemaVersion, sourceEntries);
        byte[] binaryHash = SHA256.HashData(binaryBytes);

        byte[] footer = new byte[64];
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(0, 4), (uint)sourceRegion.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(4, 4), (uint)metadataBytes.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(8, 4), FooterVersion);
        binaryHash.CopyTo(footer.AsSpan(12, 32));
        // bytes 44..56 remain zero (reserved)
        FooterMagic.CopyTo(footer.AsSpan(56, 8));

        string fullOutput = Path.GetFullPath(outputPath);
        string? outDir = Path.GetDirectoryName(fullOutput);
        if (!string.IsNullOrEmpty(outDir)) Directory.CreateDirectory(outDir);

        using (var fs = File.Create(fullOutput))
        {
            fs.Write(binaryBytes);
            fs.Write(sourceRegion);
            fs.Write(metadataBytes);
            fs.Write(footer);
        }

        if (!OperatingSystem.IsWindows())
        {
            var mode = File.GetUnixFileMode(fullOutput);
            File.SetUnixFileMode(fullOutput, mode | UnixFileMode.UserExecute | UnixFileMode.GroupExecute | UnixFileMode.OtherExecute);
        }

        Console.WriteLine(
            $"Packed AirflowSharp AFBNDL01 bundle: {fullOutput} " +
            $"(binary={binaryBytes.Length} B, source={sourceRegion.Length} B, " +
            $"metadata={metadataBytes.Length} B, dags=[{string.Join(", ", dagIds)}])");
    }

    private static byte[] BuildMetadataYaml(
        IReadOnlyList<string> dagIds,
        string schemaVersion,
        IReadOnlyList<(string Name, int Offset, int Length, string Sha256)> sources)
    {
        var sb = new StringBuilder();
        sb.AppendLine("sdk:");
        sb.AppendLine("  language: csharp");
        sb.AppendLine($"  supervisor_schema_version: \"{schemaVersion}\"");
        sb.AppendLine("dags:");
        foreach (string id in dagIds)
            sb.AppendLine($"  {id}: {{}}");

        if (sources.Count > 0)
        {
            string entry = sources[0].Name;
            sb.AppendLine($"entrypoint_path: \"{entry}\"");
            sb.AppendLine("sources:");
            foreach (var s in sources)
            {
                sb.AppendLine($"  - path: \"{s.Name}\"");
                sb.AppendLine($"    offset: {s.Offset}");
                sb.AppendLine($"    length: {s.Length}");
                sb.AppendLine($"    sha256: \"{s.Sha256}\"");
            }
            sb.AppendLine("dag_source_paths:");
            foreach (string id in dagIds)
                sb.AppendLine($"  {id}: \"{entry}\"");
        }

        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    private static string ResolveProjectFile(string projectPath)
    {
        string full = Path.GetFullPath(projectPath);
        if (File.Exists(full)) return full;
        if (Directory.Exists(full))
        {
            var csprojs = Directory.GetFiles(full, "*.csproj");
            if (csprojs.Length == 1) return csprojs[0];
            if (csprojs.Length == 0) throw new FileNotFoundException($"No .csproj found in '{full}'.");
            throw new InvalidOperationException($"Multiple .csproj files found in '{full}'. Pass the .csproj path explicitly with --project.");
        }
        throw new FileNotFoundException($"Project path '{projectPath}' not found.");
    }

    private static void PrintUsage()
    {
        Console.WriteLine("""
            airflowsharp-pack — Pack C# AirflowSharp DAGs & stub tasks into Apache Airflow 3.4+ AFBNDL01 bundles

            Usage:
              airflowsharp-pack --project <dir-or-csproj> --dag-id <id> --output <path> [options]
              airflowsharp-pack --binary <exe-path>       --dag-id <id> --output <path> [options]

            Options:
              -p, --project <path>        C# project directory or .csproj (default: current directory)
              -b, --binary <path>         Pack an already-compiled executable instead of running dotnet publish
              -o, --output <path>         Output Airflow bundle file path (required)
              -d, --dag-id <id>           DAG ID served by this bundle (repeatable, required)
              -s, --source <path>         C# source file to embed for Airflow UI Code tab (repeatable; auto-detects Program.cs)
              -r, --rid <rid>             Target runtime identifier for dotnet publish (default: linux-x64)
                  --aot                   Publish as a single-file NativeAOT binary (requires Linux + clang/zlib)
                  --schema-version <ver>  Airflow supervisor schema version (default: 2026-12-01)
            """);
    }
}
