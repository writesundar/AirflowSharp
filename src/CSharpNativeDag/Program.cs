using AirflowSharp;

// 100% Pure C# Apache Airflow 3.4 DAG — ZERO Python files anywhere!
// Both the DAG graph (parsed via DagFileParseRequest) and all task handlers
// (executed via StartupDetails) live inside this single C# program.

var runner = new AirflowTaskRunner();

runner.DefineDag("csharp_pure_dag", dag =>
{
    dag.Description = "100% pure C# Airflow DAG — zero Python files!";
    dag.DocMd = """
        ## Pure C# Airflow DAG (`csharp_pure_dag`)
        Defined and executed entirely in **C# (.NET 9)** using `Airflow.TaskSdk`
        and Airflow 3.4's `ExecutableDagImporter` + `ExecutableCoordinator`.
        """;
    dag.Tags("csharp", "pure-csharp", "native-dag", "no-python");
    dag.StartDate = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    dag.DefaultQueue = "csharp";

    var fetchOrders = dag.Task(
        "fetch_orders",
        ctx =>
        {
            var orders = new List<object?>
            {
                new Dictionary<string, object?> { ["id"] = "CS-101", ["item"] = "GPU Cluster", ["amount"] = 1200.0 },
                new Dictionary<string, object?> { ["id"] = "CS-102", ["item"] = "NVMe Array", ["amount"] = 450.0 },
                new Dictionary<string, object?> { ["id"] = "CS-103", ["item"] = "10GbE Switch", ["amount"] = 350.0 },
            };

            ctx.Log.Info("Fetched orders purely in C#", new Dictionary<string, object?>
            {
                ["order_count"] = orders.Count,
                ["dag_id"] = ctx.TaskInstance.DagId,
                ["run_id"] = ctx.DagRun.RunId,
            });
            return orders;
        },
        doc: "Generate batch of orders in C#."
    );

    var applyPricing = dag.Task(
        "apply_pricing",
        ctx =>
        {
            var orders = ctx.GetListArg("orders");
            double taxRate = ctx.GetDoubleArg("tax_rate", 0.08);
            string currency = ctx.GetVariable("demo_currency", "USD") ?? "USD";

            double subtotal = 0.0;
            foreach (var item in orders)
            {
                if (item is Dictionary<string, object?> map && map.TryGetValue("amount", out var amt) && amt is not null)
                {
                    subtotal += Convert.ToDouble(amt);
                }
            }

            double tax = Math.Round(subtotal * taxRate, 2);
            double grandTotal = Math.Round(subtotal + tax, 2);

            ctx.Log.Info("Calculated batch pricing in C#", new Dictionary<string, object?>
            {
                ["count"] = orders.Count,
                ["subtotal"] = subtotal,
                ["tax_rate"] = taxRate,
                ["tax"] = tax,
                ["grand_total"] = grandTotal,
                ["currency"] = currency,
            });

            return new Dictionary<string, object?>
            {
                ["order_count"] = orders.Count,
                ["subtotal"] = subtotal,
                ["tax"] = tax,
                ["grand_total"] = grandTotal,
                ["currency"] = currency,
                ["engine"] = "100% C# (.NET 9)",
            };
        },
        doc: "Compute subtotal, tax, and currency conversion in C#."
    )
    .WithXComArg("orders", fetchOrders)
    .WithLiteralArg("tax_rate", 0.08);

    var publishReport = dag.Task(
        "publish_report",
        ctx =>
        {
            var pricing = ctx.GetMapArg("pricing");
            string region = ctx.GetStringArg("region", "GLOBAL");

            string report =
                $"[{region}] Pure C# Pipeline Complete | " +
                $"Orders={pricing["order_count"]} | " +
                $"Subtotal={pricing["subtotal"]} | " +
                $"Tax={pricing["tax"]} | " +
                $"GrandTotal={pricing["grand_total"]} {pricing["currency"]} | " +
                $"Engine={pricing["engine"]}";

            ctx.Log.Info("Published final C# report", new Dictionary<string, object?>
            {
                ["region"] = region,
                ["report"] = report,
            });

            return report;
        },
        doc: "Format and emit the final report in C#."
    )
    .WithXComArg("pricing", applyPricing)
    .WithLiteralArg("region", "EU-CENTRAL");

    fetchOrders.Then(applyPricing).Then(publishReport);
});

return await runner.RunAsync(args);
