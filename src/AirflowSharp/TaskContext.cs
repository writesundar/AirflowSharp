using AirflowSharp.Protocol;

namespace AirflowSharp;

/// <summary>
/// Runtime context passed into every C# Airflow task handler.
/// Provides access to task metadata, resolved <c>@task.stub</c> / native DAG arguments,
/// structured logging, XCom pull/push, Variables, Connections, and secret masking.
/// </summary>
public sealed class TaskContext
{
    private readonly SupervisorClient _comms;

    public StartupDetails Startup { get; }
    public TaskInstanceInfo TaskInstance => Startup.TaskInstance;
    public DagRunInfo DagRun => Startup.TiContext.DagRun;
    public SupervisorLogger Log { get; }
    public IReadOnlyDictionary<string, object?> Args { get; }

    internal TaskContext(
        StartupDetails startup,
        SupervisorClient comms,
        SupervisorLogger logger,
        IReadOnlyDictionary<string, object?> resolvedArgs)
    {
        Startup = startup;
        _comms = comms;
        Log = logger;
        Args = resolvedArgs;
    }

    public object? GetArg(string name) => Args.TryGetValue(name, out var val) ? val : null;

    public string GetStringArg(string name, string defaultValue = "")
        => Args.TryGetValue(name, out var v) && v is not null ? v.ToString()! : defaultValue;

    public long GetInt64Arg(string name, long defaultValue = 0)
        => Args.TryGetValue(name, out var v) && v is not null ? Convert.ToInt64(v) : defaultValue;

    public double GetDoubleArg(string name, double defaultValue = 0.0)
        => Args.TryGetValue(name, out var v) && v is not null ? Convert.ToDouble(v) : defaultValue;

    public bool GetBoolArg(string name, bool defaultValue = false)
        => Args.TryGetValue(name, out var v) && v is not null ? Convert.ToBoolean(v) : defaultValue;

    public IReadOnlyDictionary<string, object?> GetMapArg(string name)
        => Args.TryGetValue(name, out var v) && v is Dictionary<string, object?> map
            ? map
            : new Dictionary<string, object?>();

    public IReadOnlyList<object?> GetListArg(string name)
        => Args.TryGetValue(name, out var v) && v is List<object?> list
            ? list
            : Array.Empty<object?>();

    public object? XComPull(string taskId, string key = "return_value", int? mapIndex = null, bool includePriorDates = false)
    {
        var req = new Dictionary<string, object?>
        {
            ["type"] = "GetXCom",
            ["dag_id"] = TaskInstance.DagId,
            ["run_id"] = TaskInstance.RunId,
            ["task_id"] = taskId,
            ["key"] = key,
            ["include_prior_dates"] = includePriorDates,
        };
        if (mapIndex is not null) req["map_index"] = mapIndex.Value;
        var resp = _comms.SendRequest(req);
        return resp is not null && resp.TryGetValue("value", out var val) ? val : null;
    }

    public void XComPush(string key, object? value, bool dagResult = false)
    {
        _comms.SendRequest(new Dictionary<string, object?>
        {
            ["type"] = "SetXCom",
            ["dag_id"] = TaskInstance.DagId,
            ["run_id"] = TaskInstance.RunId,
            ["task_id"] = TaskInstance.TaskId,
            ["key"] = key,
            ["value"] = value,
            ["map_index"] = TaskInstance.MapIndex,
            ["dag_result"] = dagResult,
        });
    }

    public string? GetVariable(string key, string? defaultValue = null)
    {
        try
        {
            var resp = _comms.SendRequest(new Dictionary<string, object?> { ["type"] = "GetVariable", ["key"] = key });
            return resp is not null && resp.TryGetValue("value", out var v) && v is not null ? v.ToString() : defaultValue;
        }
        catch (AirflowRuntimeException ex) when (ex.ErrorType == "VARIABLE_NOT_FOUND")
        {
            return defaultValue;
        }
    }

    public void SetVariable(string key, string? value, string? description = null)
    {
        _comms.SendRequest(new Dictionary<string, object?>
        {
            ["type"] = "PutVariable",
            ["key"] = key,
            ["value"] = value,
            ["description"] = description,
        });
    }

    public ConnectionInfo? GetConnection(string connId)
    {
        try
        {
            var resp = _comms.SendRequest(new Dictionary<string, object?> { ["type"] = "GetConnection", ["conn_id"] = connId });
            return resp is not null ? ConnectionInfo.FromMap(resp) : null;
        }
        catch (AirflowRuntimeException ex) when (ex.ErrorType == "CONNECTION_NOT_FOUND")
        {
            return null;
        }
    }

    public void MaskSecret(string secretValue, string? name = null)
    {
        _comms.SendRequest(new Dictionary<string, object?>
        {
            ["type"] = "MaskSecret",
            ["value"] = secretValue,
            ["name"] = name,
        });
    }
}
