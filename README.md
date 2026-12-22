# AirflowSharp

**Unofficial C# Task SDK & Bundle Packer for Apache Airflow 3.4+.**

Write **100% pure C# Airflow DAGs** (zero Python files) or implement **C# `@task.stub` handlers** called from Python DAGs — running natively on stock Apache Airflow 3.4+'s `ExecutableCoordinator` with zero plugins or core Airflow patches.

---

## Key Benefits

- **100% C# or Hybrid Python + C#:** Author entire DAGs (schedules, task dependencies, arguments, and handlers) purely in C#, or keep Python orchestration/providers and delegate heavy `.NET` steps via `@task.stub(queue="csharp")`.
- **Zero Airflow Core Changes:** Speaks Airflow 3.4+'s official Task Execution Interface (`--comm` MessagePack RPC, `--logs` structured JSON channel, `AFBNDL01` binary bundles) using stock `ExecutableCoordinator`.
- **Zero External NuGet Dependencies & NativeAOT Ready:** Built-in zero-reflection MessagePack codec — compiles cleanly under both standard `.NET 9` and single-file **NativeAOT** (no `.NET` runtime needed on Airflow workers).
- **Full Runtime Features:** Automatic `@task.stub` `arg_bindings` resolution (inline literals + upstream XComs), `XComPull`/`XComPush`, `GetVariable`/`SetVariable`, `GetConnection`, `MaskSecret`, and structured JSON logs visible directly in Airflow's task log viewer.
- **C# Source Code in Airflow UI:** `airflowsharp-pack` embeds your `.cs` source files into the bundle so Airflow's Web UI **Code** tab renders your C# code (`language: csharp`).
- **Reuse Your .NET Ecosystem:** Call EF Core, Dapper, SQL Server, Azure SDKs, gRPC, LINQ, and existing enterprise domain libraries directly from Airflow tasks without Python rewrites or `DockerOperator` overhead.

---

## Installation

### 1. Install the SDK & CLI Packer from NuGet

```bash
# Create or navigate to your .NET 9 project
dotnet new console -n MyAirflowDags
cd MyAirflowDags

# Add the AirflowSharp SDK package
dotnet add package AirflowSharp

# Install the zero-Python bundle packer CLI tool
dotnet tool install -g AirflowSharp.Pack
```

### 2. Configure Apache Airflow 3.4+

Add `ExecutableCoordinator` for the `"csharp"` queue in `airflow.cfg` (or equivalent `AIRFLOW__*` environment variables):

```ini
[sdk]
coordinators = {
    "csharp": {
      "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
      "kwargs": { "task_handler_bundle_name": "csharp-task-handlers" }
    }
  }
queue_to_coordinator = { "csharp": "csharp" }
```

*(For 100% pure C# DAGs placed directly in a DAG bundle, `task_handler_bundle_name` is optional — Airflow runs each bundle binary directly for both DAG parsing and task execution.)*

---

## Example 1: 100% Pure C# DAG + Tasks (Zero Python)

`Program.cs`:

```csharp
using AirflowSharp;

var runner = new AirflowTaskRunner();

runner.DefineDag("csharp_pure_dag", dag =>
{
    dag.Description = "100% pure C# Airflow DAG — zero Python files!";
    dag.Tags("csharp", "native-dag");
    dag.CronSchedule = null; // or e.g. "0 6 * * *"
    dag.DefaultQueue = "csharp";

    var fetchOrders = dag.Task("fetch_orders", ctx =>
    {
        ctx.Log.Info("Fetching orders in C#");
        return new List<object?>
        {
            new Dictionary<string, object?> { ["id"] = "CS-101", ["amount"] = 1200.0 },
            new Dictionary<string, object?> { ["id"] = "CS-102", ["amount"] = 450.0 },
        };
    });

    var applyPricing = dag.Task("apply_pricing", ctx =>
    {
        var orders = ctx.GetListArg("orders");
        double taxRate = ctx.GetDoubleArg("tax_rate", 0.08);
        string currency = ctx.GetVariable("demo_currency", "USD") ?? "USD";

        double subtotal = orders
            .OfType<Dictionary<string, object?>>()
            .Sum(o => Convert.ToDouble(o["amount"]));

        double total = Math.Round(subtotal * (1 + taxRate), 2);
        ctx.Log.Info("Computed batch total", new Dictionary<string, object?>
        {
            ["subtotal"] = subtotal,
            ["total"] = total,
            ["currency"] = currency,
        });

        return new Dictionary<string, object?>
        {
            ["subtotal"] = subtotal,
            ["total"] = total,
            ["currency"] = currency,
        };
    })
    .WithXComArg("orders", fetchOrders)
    .WithLiteralArg("tax_rate", 0.08);

    var publishReport = dag.Task("publish_report", ctx =>
    {
        var pricing = ctx.GetMapArg("pricing");
        string report = $"Total = {pricing["total"]} {pricing["currency"]}";
        ctx.Log.Info(report);
        return report;
    })
    .WithXComArg("pricing", applyPricing);

    fetchOrders.Then(applyPricing).Then(publishReport);
});

return await runner.RunAsync(args);
```

Build & pack into an Airflow `AFBNDL01` bundle (one command — no Python needed):

```bash
# Standard self-contained Linux x64 bundle
airflowsharp-pack --project . --dag-id csharp_pure_dag --output ./dist/csharp-pure-dag

# Or single-file NativeAOT Linux x64 binary (run on Linux/CI with clang + zlib1g-dev)
airflowsharp-pack --project . --aot --dag-id csharp_pure_dag --output ./dist/csharp-pure-dag
```

Drop `./dist/` into your Airflow DAG bundle folder — Airflow discovers `csharp_pure_dag`, displays `Program.cs` in the UI **Code** tab, and executes every task in C#.

---

## Example 2: Hybrid — Python DAG + C# `@task.stub`

`dags/csharp_stub_demo.py`:

```python
from datetime import datetime
from airflow.sdk import dag, task

@dag(dag_id="csharp_stub_demo", start_date=datetime(2026, 1, 1), schedule=None)
def csharp_stub_demo():
    @task
    def generate_order() -> dict:
        return {"order_id": "ORD-42", "subtotal": 250.0}

    @task.stub(queue="csharp")
    def csharp_enrich_order(order: dict, tax_rate: float = 0.08) -> dict:
        ...

    @task
    def summarize(enriched: dict) -> str:
        return f"Order {enriched['order_id']} total = {enriched['total']}"

    summarize(csharp_enrich_order(generate_order(), tax_rate=0.08))

csharp_stub_demo()
```

C# handler (`Program.cs`):

```csharp
using AirflowSharp;

var runner = new AirflowTaskRunner()
    .RegisterTask("csharp_stub_demo", "csharp_enrich_order", ctx =>
    {
        var order = ctx.GetMapArg("order");
        double taxRate = ctx.GetDoubleArg("tax_rate", 0.08);
        double subtotal = Convert.ToDouble(order["subtotal"]);

        return new Dictionary<string, object?>
        {
            ["order_id"] = order["order_id"],
            ["total"] = Math.Round(subtotal * (1 + taxRate), 2),
        };
    });

return await runner.RunAsync(args);
```

Pack into your `csharp-task-handlers` bundle:

```bash
airflowsharp-pack --project . --dag-id csharp_stub_demo --output ./bundles/csharp-tasks
```

---

## Disclaimer

AirflowSharp is an independent open-source community project licensed under **Apache-2.0** and is not affiliated with or endorsed by the Apache Software Foundation.
