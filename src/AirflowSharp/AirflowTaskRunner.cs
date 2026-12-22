using AirflowSharp.Protocol;

namespace AirflowSharp;

/// <summary>
/// Delegate for an async C# Airflow task handler. Any non-null return value is automatically
/// pushed to XCom under <c>"return_value"</c>.
/// </summary>
public delegate Task<object?> AirflowTaskHandler(TaskContext context, CancellationToken cancellationToken);

/// <summary>
/// Entrypoint for both 100% pure C# Airflow DAGs (<see cref="DefineDag"/>) and C# stub task
/// handlers for Python <c>@task.stub</c> DAGs (<see cref="RegisterTask(string, string, AirflowTaskHandler)"/>).
/// </summary>
public sealed class AirflowTaskRunner
{
    public const string SupervisorSchemaVersion = "2026-12-01";

    private readonly Dictionary<(string? DagId, string TaskId), AirflowTaskHandler> _handlers = new();
    private readonly List<CSharpDagDefinition> _dags = new();

    public AirflowTaskRunner DefineDag(string dagId, Action<CSharpDagDefinition> configure)
    {
        var dag = new CSharpDagDefinition(dagId);
        configure(dag);
        _dags.Add(dag);
        foreach (var task in dag.Tasks) _handlers[(dag.DagId, task.TaskId)] = task.Handler;
        return this;
    }

    public AirflowTaskRunner RegisterTask(string dagId, string taskId, AirflowTaskHandler handler)
    {
        _handlers[(dagId, taskId)] = handler;
        return this;
    }

    public AirflowTaskRunner RegisterTask(string dagId, string taskId, Func<TaskContext, object?> handler)
    {
        _handlers[(dagId, taskId)] = (ctx, _) => Task.FromResult(handler(ctx));
        return this;
    }

    public AirflowTaskRunner RegisterTask(string taskId, AirflowTaskHandler handler)
    {
        _handlers[(null, taskId)] = handler;
        return this;
    }

    public AirflowTaskRunner RegisterTask(string taskId, Func<TaskContext, object?> handler)
    {
        _handlers[(null, taskId)] = (ctx, _) => Task.FromResult(handler(ctx));
        return this;
    }

    public async Task<int> RunAsync(string[] args, CancellationToken cancellationToken = default)
    {
        string? commAddr = null;
        string? logsAddr = null;

        foreach (string arg in args)
        {
            if (arg.StartsWith("--comm=", StringComparison.Ordinal)) commAddr = arg["--comm=".Length..];
            else if (arg.StartsWith("--logs=", StringComparison.Ordinal)) logsAddr = arg["--logs=".Length..];
        }

        if (string.IsNullOrWhiteSpace(commAddr) || string.IsNullOrWhiteSpace(logsAddr))
        {
            Console.Error.WriteLine("Usage: <bundle> --comm=<host:port> --logs=<host:port>");
            return 2;
        }

        using var logger = SupervisorLogger.Connect(logsAddr, "task.csharp");
        using var comms = SupervisorClient.Connect(commAddr);
        return await ExecuteConnectedAsync(comms, logger, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<int> ExecuteConnectedAsync(
        SupervisorClient comms,
        SupervisorLogger logger,
        CancellationToken cancellationToken = default)
    {
        Dictionary<string, object?> initial = comms.ReadInitialMessage();
        string? msgType = initial.TryGetValue("type", out var t) ? t?.ToString() : null;

        if (string.Equals(msgType, "DagFileParseRequest", StringComparison.Ordinal))
            return HandleDagFileParse(DagFileParseRequest.FromMap(initial), comms, logger);

        StartupDetails startup = StartupDetails.FromMap(initial);
        var ti = startup.TaskInstance;

        logger.Info("AirflowSharp received StartupDetails", new Dictionary<string, object?>
        {
            ["dag_id"] = ti.DagId,
            ["task_id"] = ti.TaskId,
            ["run_id"] = ti.RunId,
            ["try_number"] = ti.TryNumber,
            ["runtime"] = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
        });

        AirflowTaskHandler? handler = ResolveHandler(ti.DagId, ti.TaskId);
        if (handler is null)
        {
            string msg = $"No C# task handler registered for dag_id='{ti.DagId}', task_id='{ti.TaskId}'.";
            logger.Error(msg);
            ReportFailure(comms, startup, msg);
            return 0;
        }

        try
        {
            var resolvedArgs = ResolveArgBindings(startup, comms, logger);
            var ctx = new TaskContext(startup, comms, logger, resolvedArgs);

            object? result = await handler(ctx, cancellationToken).ConfigureAwait(false);
            if (result is not null)
            {
                ctx.XComPush("return_value", result);
                logger.Info("Pushed return_value to XCom", new Dictionary<string, object?>
                {
                    ["task_id"] = ti.TaskId,
                    ["value_type"] = result.GetType().Name,
                });
            }

            ReportSuccess(comms);
            logger.Info("C# task completed successfully", new Dictionary<string, object?>
            {
                ["dag_id"] = ti.DagId,
                ["task_id"] = ti.TaskId,
            });
            return 0;
        }
        catch (Exception ex)
        {
            logger.Error($"C# task '{ti.TaskId}' failed with {ex.GetType().Name}: {ex.Message}", ex);
            try { ReportFailure(comms, startup, $"{ex.GetType().Name}: {ex.Message}"); return 0; }
            catch { return 1; }
        }
    }

    private int HandleDagFileParse(DagFileParseRequest req, SupervisorClient comms, SupervisorLogger logger)
    {
        string relPath = ComputeRelativePath(req.BundlePath, req.File);
        logger.Info("AirflowSharp parsing native C# DAGs", new Dictionary<string, object?>
        {
            ["file"] = req.File,
            ["bundle_name"] = req.BundleName,
            ["relative_path"] = relPath,
            ["dag_count"] = _dags.Count,
        });

        var serializedDags = new List<object?>(_dags.Count);
        string nowIso = DateTimeOffset.UtcNow.ToString("O");
        foreach (var dag in _dags)
        {
            serializedDags.Add(new Dictionary<string, object?>
            {
                ["data"] = dag.ToSerializedDag(req.File, relPath, req.BundleName),
                ["last_loaded"] = nowIso,
            });
        }

        comms.SendRequest(new Dictionary<string, object?>
        {
            ["type"] = "DagFileParsingResult",
            ["fileloc"] = req.File,
            ["serialized_dags"] = serializedDags,
            ["warnings"] = new List<object?>(),
            ["import_errors"] = new Dictionary<string, object?>(),
            ["parsed_definitions"] = new List<object?> { relPath },
            ["dag_source_codes"] = new Dictionary<string, object?>(),
        });

        logger.Info("Sent DagFileParsingResult to Airflow DAG processor", new Dictionary<string, object?>
        {
            ["dag_ids"] = string.Join(", ", _dags.Select(d => d.DagId)),
        });
        return 0;
    }

    private static string ComputeRelativePath(string bundlePath, string filePath)
    {
        if (string.IsNullOrWhiteSpace(bundlePath)) return Path.GetFileName(filePath);
        string normBundle = bundlePath.Replace('\\', '/').TrimEnd('/');
        string normFile = filePath.Replace('\\', '/');
        if (normFile.StartsWith(normBundle + "/", StringComparison.Ordinal))
            return normFile[(normBundle.Length + 1)..];
        return Path.GetFileName(normFile);
    }

    private AirflowTaskHandler? ResolveHandler(string dagId, string taskId)
    {
        if (_handlers.TryGetValue((dagId, taskId), out var exact)) return exact;
        if (_handlers.TryGetValue((null, taskId), out var fallback)) return fallback;
        return null;
    }

    private static Dictionary<string, object?> ResolveArgBindings(
        StartupDetails startup, SupervisorClient comms, SupervisorLogger logger)
    {
        var resolved = new Dictionary<string, object?>(StringComparer.Ordinal);
        var ti = startup.TaskInstance;

        foreach (var binding in startup.TiContext.ArgBindings)
        {
            if (string.Equals(binding.Kind, "xcom", StringComparison.OrdinalIgnoreCase)
                && !string.IsNullOrEmpty(binding.UpstreamTaskId))
            {
                logger.Debug("Resolving XCom arg binding", new Dictionary<string, object?>
                {
                    ["arg"] = binding.Name,
                    ["upstream_task_id"] = binding.UpstreamTaskId,
                });

                var resp = comms.SendRequest(new Dictionary<string, object?>
                {
                    ["type"] = "GetXCom",
                    ["dag_id"] = ti.DagId,
                    ["run_id"] = ti.RunId,
                    ["task_id"] = binding.UpstreamTaskId,
                    ["key"] = "return_value",
                    ["include_prior_dates"] = false,
                });
                resolved[binding.Name] = resp is not null && resp.TryGetValue("value", out var v) ? v : null;
            }
            else
            {
                resolved[binding.Name] = binding.LiteralValue;
            }
        }
        return resolved;
    }

    private static void ReportSuccess(SupervisorClient comms)
    {
        comms.SendRequest(new Dictionary<string, object?>
        {
            ["type"] = "SucceedTask",
            ["state"] = "success",
            ["end_date"] = DateTimeOffset.UtcNow.ToString("O"),
            ["task_outlets"] = new List<object?>(),
            ["outlet_events"] = new List<object?>(),
        });
    }

    private static void ReportFailure(SupervisorClient comms, StartupDetails startup, string reason)
    {
        string truncated = reason.Length > 500 ? reason[..500] : reason;
        string endDate = DateTimeOffset.UtcNow.ToString("O");

        if (startup.TiContext.ShouldRetry)
        {
            comms.SendRequest(new Dictionary<string, object?>
            {
                ["type"] = "RetryTask",
                ["state"] = "up_for_retry",
                ["end_date"] = endDate,
                ["retry_reason"] = truncated,
            });
        }
        else
        {
            comms.SendRequest(new Dictionary<string, object?>
            {
                ["type"] = "TaskState",
                ["state"] = "failed",
                ["end_date"] = endDate,
                ["retry_reason"] = truncated,
            });
        }
    }
}
