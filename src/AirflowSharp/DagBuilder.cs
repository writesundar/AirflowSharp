namespace AirflowSharp;

/// <summary>
/// Fluent builder for a single task inside a native C# Airflow DAG.
/// </summary>
public sealed class CSharpTaskDefinition
{
    private readonly List<string> _downstreamTaskIds = new();
    private readonly List<Dictionary<string, object?>> _argBindings = new();

    public string TaskId { get; }
    public string Queue { get; set; }
    public string? DocMd { get; set; }
    public int Retries { get; set; }
    public double RetryDelaySeconds { get; set; } = 300.0;
    public string UiColor { get; set; } = "#512bd4";
    public string UiFgColor { get; set; } = "#ffffff";
    public AirflowTaskHandler Handler { get; }

    public IReadOnlyList<string> DownstreamTaskIds => _downstreamTaskIds;
    public IReadOnlyList<Dictionary<string, object?>> ArgBindings => _argBindings;

    internal CSharpTaskDefinition(string taskId, string defaultQueue, AirflowTaskHandler handler, string? docMd = null)
    {
        TaskId = taskId;
        Queue = defaultQueue;
        Handler = handler;
        DocMd = docMd;
    }

    public CSharpTaskDefinition Then(CSharpTaskDefinition next)
    {
        if (!_downstreamTaskIds.Contains(next.TaskId, StringComparer.Ordinal))
            _downstreamTaskIds.Add(next.TaskId);
        return next;
    }

    public CSharpTaskDefinition WithXComArg(string argName, CSharpTaskDefinition upstream)
    {
        upstream.Then(this);
        _argBindings.Add(new Dictionary<string, object?>
        {
            ["name"] = argName,
            ["kind"] = "xcom",
            ["task_id"] = upstream.TaskId,
        });
        return this;
    }

    public CSharpTaskDefinition WithLiteralArg(string argName, object? value)
    {
        _argBindings.Add(new Dictionary<string, object?>
        {
            ["name"] = argName,
            ["kind"] = "literal",
            ["value"] = value,
            ["from_default"] = false,
        });
        return this;
    }

    internal Dictionary<string, object?> ToSerializedTask()
    {
        var taskVar = new Dictionary<string, object?>
        {
            ["task_id"] = TaskId,
            ["task_type"] = "CSharpTask",
            ["_task_module"] = "AirflowSharp",
            ["_operator_name"] = "C# Task",
            ["queue"] = Queue,
            ["ui_color"] = UiColor,
            ["ui_fgcolor"] = UiFgColor,
            ["downstream_task_ids"] = _downstreamTaskIds.Cast<object?>().ToList(),
            ["retries"] = Retries,
            ["retry_delay"] = RetryDelaySeconds,
            ["template_fields"] = new List<object?>(),
        };

        if (!string.IsNullOrEmpty(DocMd)) taskVar["doc_md"] = DocMd;
        if (_argBindings.Count > 0)
        {
            taskVar["is_stub"] = true;
            taskVar["_arg_bindings"] = _argBindings.Cast<object?>().ToList();
        }

        return new Dictionary<string, object?>
        {
            ["__type"] = "operator",
            ["__var"] = taskVar,
        };
    }
}

/// <summary>
/// Fluent builder for defining a 100% native C# Airflow DAG (zero Python required).
/// Serializes directly to Apache Airflow 3.4's version 3 DAG serialization schema.
/// </summary>
public sealed class CSharpDagDefinition
{
    private readonly List<CSharpTaskDefinition> _tasks = new();
    private readonly List<string> _tags = new();

    public string DagId { get; }
    public string? Description { get; set; }
    public string? DocMd { get; set; }
    public DateTimeOffset StartDate { get; set; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    public string? CronSchedule { get; set; }
    public string Timezone { get; set; } = "UTC";
    public bool Catchup { get; set; } = false;
    public string DefaultQueue { get; set; } = "csharp";

    public IReadOnlyList<CSharpTaskDefinition> Tasks => _tasks;

    internal CSharpDagDefinition(string dagId)
    {
        DagId = dagId;
    }

    public CSharpDagDefinition Tags(params string[] tags)
    {
        foreach (string tag in tags)
            if (!_tags.Contains(tag, StringComparer.Ordinal))
                _tags.Add(tag);
        return this;
    }

    public CSharpTaskDefinition Task(string taskId, AirflowTaskHandler handler, string? doc = null)
    {
        var task = new CSharpTaskDefinition(taskId, DefaultQueue, handler, doc);
        _tasks.Add(task);
        return task;
    }

    public CSharpTaskDefinition Task(string taskId, Func<TaskContext, object?> handler, string? doc = null)
        => Task(taskId, (ctx, _) => System.Threading.Tasks.Task.FromResult(handler(ctx)), doc);

    internal Dictionary<string, object?> ToSerializedDag(string fileloc, string relativeFileloc, string bundleName)
    {
        var children = new Dictionary<string, object?>(_tasks.Count, StringComparer.Ordinal);
        var serializedTasks = new List<object?>(_tasks.Count);

        foreach (var task in _tasks)
        {
            children[task.TaskId] = new List<object?> { "operator", task.TaskId };
            serializedTasks.Add(task.ToSerializedTask());
        }

        Dictionary<string, object?> timetable = string.IsNullOrWhiteSpace(CronSchedule)
            ? new Dictionary<string, object?>
            {
                ["__type"] = "airflow.timetables.simple.NullTimetable",
                ["__var"] = new Dictionary<string, object?>(),
            }
            : new Dictionary<string, object?>
            {
                ["__type"] = "airflow.timetables.trigger.CronTriggerTimetable",
                ["__var"] = new Dictionary<string, object?>
                {
                    ["expression"] = CronSchedule,
                    ["timezone"] = Timezone,
                },
            };

        var dagBody = new Dictionary<string, object?>
        {
            ["dag_id"] = DagId,
            ["fileloc"] = fileloc,
            ["relative_fileloc"] = relativeFileloc,
            ["bundle_name"] = bundleName,
            ["catchup"] = Catchup,
            ["start_date"] = (double)StartDate.ToUnixTimeSeconds(),
            ["timezone"] = Timezone,
            ["tags"] = _tags.Cast<object?>().ToList(),
            ["timetable"] = timetable,
            ["task_group"] = new Dictionary<string, object?>
            {
                ["_group_id"] = null,
                ["group_display_name"] = "",
                ["prefix_group_id"] = true,
                ["tooltip"] = "",
                ["ui_color"] = "CornflowerBlue",
                ["ui_fgcolor"] = "#000",
                ["children"] = children,
                ["upstream_group_ids"] = new List<object?>(),
                ["downstream_group_ids"] = new List<object?>(),
                ["upstream_task_ids"] = new List<object?>(),
                ["downstream_task_ids"] = new List<object?>(),
            },
            ["tasks"] = serializedTasks,
            ["dag_dependencies"] = new List<object?>(),
            ["edge_info"] = new Dictionary<string, object?>(),
            ["params"] = new List<object?>(),
        };

        if (!string.IsNullOrEmpty(Description)) dagBody["description"] = Description;
        if (!string.IsNullOrEmpty(DocMd)) dagBody["doc_md"] = DocMd;

        return new Dictionary<string, object?> { ["__version"] = 3, ["dag"] = dagBody };
    }
}
