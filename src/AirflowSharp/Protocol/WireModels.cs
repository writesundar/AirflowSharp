namespace AirflowSharp.Protocol;

public sealed record TaskInstanceInfo(
    string Id,
    string DagId,
    string TaskId,
    string RunId,
    int TryNumber,
    int MapIndex,
    string Queue)
{
    public static TaskInstanceInfo FromMap(Dictionary<string, object?> m) => new(
        Id: WireHelpers.GetString(m, "id") ?? string.Empty,
        DagId: WireHelpers.GetString(m, "dag_id") ?? string.Empty,
        TaskId: WireHelpers.GetString(m, "task_id") ?? string.Empty,
        RunId: WireHelpers.GetString(m, "run_id") ?? string.Empty,
        TryNumber: WireHelpers.GetInt(m, "try_number", 1),
        MapIndex: WireHelpers.GetInt(m, "map_index", -1),
        Queue: WireHelpers.GetString(m, "queue") ?? "default"
    );
}

public sealed record DagRunInfo(
    string DagId,
    string RunId,
    DateTimeOffset? LogicalDate,
    DateTimeOffset? RunAfter,
    string? RunType,
    IReadOnlyDictionary<string, object?> Conf)
{
    public static DagRunInfo FromMap(Dictionary<string, object?> m) => new(
        DagId: WireHelpers.GetString(m, "dag_id") ?? string.Empty,
        RunId: WireHelpers.GetString(m, "run_id") ?? string.Empty,
        LogicalDate: WireHelpers.GetDateTimeOffset(m, "logical_date"),
        RunAfter: WireHelpers.GetDateTimeOffset(m, "run_after"),
        RunType: WireHelpers.GetString(m, "run_type"),
        Conf: WireHelpers.GetMap(m, "conf") ?? new Dictionary<string, object?>()
    );
}

public sealed record TaskArgBinding(
    string Name,
    string Kind,
    string? UpstreamTaskId,
    object? LiteralValue,
    bool FromDefault)
{
    public static TaskArgBinding FromMap(Dictionary<string, object?> m) => new(
        Name: WireHelpers.GetString(m, "name") ?? string.Empty,
        Kind: WireHelpers.GetString(m, "kind") ?? "literal",
        UpstreamTaskId: WireHelpers.GetString(m, "task_id"),
        LiteralValue: m.TryGetValue("value", out var v) ? v : null,
        FromDefault: WireHelpers.GetBool(m, "from_default", false)
    );
}

public sealed record TIRunContextInfo(
    DagRunInfo DagRun,
    int MaxTries,
    bool ShouldRetry,
    IReadOnlyList<TaskArgBinding> ArgBindings)
{
    public static TIRunContextInfo FromMap(Dictionary<string, object?> m)
    {
        var dagRunMap = WireHelpers.GetMap(m, "dag_run") ?? new Dictionary<string, object?>();
        var bindings = new List<TaskArgBinding>();
        if (m.TryGetValue("arg_bindings", out var rawBindings) && rawBindings is List<object?> list)
        {
            foreach (var item in list)
            {
                if (item is Dictionary<string, object?> bm)
                    bindings.Add(TaskArgBinding.FromMap(bm));
            }
        }
        return new TIRunContextInfo(
            DagRun: DagRunInfo.FromMap(dagRunMap),
            MaxTries: WireHelpers.GetInt(m, "max_tries", 0),
            ShouldRetry: WireHelpers.GetBool(m, "should_retry", false),
            ArgBindings: bindings
        );
    }
}

public sealed record StartupDetails(
    TaskInstanceInfo TaskInstance,
    string DagRelPath,
    DateTimeOffset StartDate,
    TIRunContextInfo TiContext)
{
    public static StartupDetails FromMap(Dictionary<string, object?> m)
    {
        var tiMap = WireHelpers.GetMap(m, "ti")
            ?? throw new InvalidDataException("StartupDetails missing 'ti' map.");
        var ctxMap = WireHelpers.GetMap(m, "ti_context")
            ?? throw new InvalidDataException("StartupDetails missing 'ti_context' map.");

        return new StartupDetails(
            TaskInstance: TaskInstanceInfo.FromMap(tiMap),
            DagRelPath: WireHelpers.GetString(m, "dag_rel_path") ?? string.Empty,
            StartDate: WireHelpers.GetDateTimeOffset(m, "start_date") ?? DateTimeOffset.UtcNow,
            TiContext: TIRunContextInfo.FromMap(ctxMap)
        );
    }
}

public sealed record DagFileParseRequest(
    string File,
    string BundlePath,
    string BundleName)
{
    public static DagFileParseRequest FromMap(Dictionary<string, object?> m) => new(
        File: WireHelpers.GetString(m, "file") ?? string.Empty,
        BundlePath: WireHelpers.GetString(m, "bundle_path") ?? string.Empty,
        BundleName: WireHelpers.GetString(m, "bundle_name") ?? "dags-folder"
    );
}

public sealed record ConnectionInfo(
    string ConnId,
    string ConnType,
    string? Host,
    string? Schema,
    string? Login,
    string? Password,
    int? Port,
    string? Extra)
{
    public static ConnectionInfo FromMap(Dictionary<string, object?> m) => new(
        ConnId: WireHelpers.GetString(m, "conn_id") ?? string.Empty,
        ConnType: WireHelpers.GetString(m, "conn_type") ?? string.Empty,
        Host: WireHelpers.GetString(m, "host"),
        Schema: WireHelpers.GetString(m, "schema"),
        Login: WireHelpers.GetString(m, "login"),
        Password: WireHelpers.GetString(m, "password"),
        Port: m.TryGetValue("port", out var p) && p is not null ? Convert.ToInt32(p) : null,
        Extra: WireHelpers.GetString(m, "extra")
    );
}

internal static class WireHelpers
{
    public static string? GetString(Dictionary<string, object?> m, string key)
        => m.TryGetValue(key, out var v) && v is not null ? v.ToString() : null;

    public static int GetInt(Dictionary<string, object?> m, string key, int defaultValue = 0)
        => m.TryGetValue(key, out var v) && v is not null ? Convert.ToInt32(v) : defaultValue;

    public static bool GetBool(Dictionary<string, object?> m, string key, bool defaultValue = false)
        => m.TryGetValue(key, out var v) && v is bool b ? b : defaultValue;

    public static Dictionary<string, object?>? GetMap(Dictionary<string, object?> m, string key)
        => m.TryGetValue(key, out var v) ? v as Dictionary<string, object?> : null;

    public static DateTimeOffset? GetDateTimeOffset(Dictionary<string, object?> m, string key)
    {
        if (!m.TryGetValue(key, out var v) || v is null) return null;
        if (v is DateTimeOffset dto) return dto;
        if (v is DateTime dt) return new DateTimeOffset(dt.ToUniversalTime(), TimeSpan.Zero);
        if (v is string s && DateTimeOffset.TryParse(s, out var parsed)) return parsed;
        return null;
    }
}
