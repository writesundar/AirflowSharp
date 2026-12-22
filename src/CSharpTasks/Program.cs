using AirflowSharp;

var runner = new AirflowTaskRunner()
    // C# stub task #1: receives Python's order dict + tax_rate literal via @task.stub arg_bindings,
    // reads an optional Airflow Variable, enriches the order, and returns a dict (auto-pushed to XCom).
    .RegisterTask("csharp_stub_demo", "csharp_enrich_order", ctx =>
    {
        var order = ctx.GetMapArg("order");
        double taxRate = ctx.GetDoubleArg("tax_rate", 0.08);
        string currency = ctx.GetVariable("demo_currency", "USD") ?? "USD";

        string orderId = order.TryGetValue("order_id", out var idObj) && idObj is not null
            ? idObj.ToString()!
            : "ORD-UNKNOWN";
        double subtotal = order.TryGetValue("subtotal", out var subObj) && subObj is not null
            ? Convert.ToDouble(subObj)
            : 0.0;

        double tax = Math.Round(subtotal * taxRate, 2);
        double total = Math.Round(subtotal + tax, 2);

        ctx.Log.Info("Enriching order in C#", new Dictionary<string, object?>
        {
            ["order_id"] = orderId,
            ["subtotal"] = subtotal,
            ["tax_rate"] = taxRate,
            ["tax"] = tax,
            ["total"] = total,
            ["currency"] = currency,
            ["dag_run_id"] = ctx.DagRun.RunId,
        });

        // Demonstrate explicit custom XCom push alongside return_value
        ctx.XComPush("processed_by", "Airflow.TaskSdk (.NET 9 / C#)");

        return new Dictionary<string, object?>
        {
            ["order_id"] = orderId,
            ["subtotal"] = subtotal,
            ["tax"] = tax,
            ["total"] = total,
            ["currency"] = currency,
            ["enriched_by"] = "C#",
            ["enriched_at_utc"] = DateTimeOffset.UtcNow.ToString("O"),
        };
    })
    // C# stub task #2: pulls the enriched order from the previous C# stub task via arg_bindings,
    // computes a risk score & tier, and returns the scored payload back to Python.
    .RegisterTask("csharp_stub_demo", "csharp_score_order", ctx =>
    {
        var enriched = ctx.GetMapArg("enriched_order");
        double threshold = ctx.GetDoubleArg("vip_threshold", 100.0);

        string orderId = enriched.TryGetValue("order_id", out var idObj) && idObj is not null
            ? idObj.ToString()!
            : "ORD-UNKNOWN";
        double total = enriched.TryGetValue("total", out var totObj) && totObj is not null
            ? Convert.ToDouble(totObj)
            : 0.0;

        // Also pull the custom XCom pushed by the upstream C# task
        var upstreamEngine = ctx.XComPull("csharp_enrich_order", "processed_by")?.ToString() ?? "unknown";

        string tier = total >= threshold ? "VIP" : "STANDARD";
        int riskScore = total >= 500 ? 45 : 12;

        ctx.Log.Info("Scored order in C#", new Dictionary<string, object?>
        {
            ["order_id"] = orderId,
            ["total"] = total,
            ["tier"] = tier,
            ["risk_score"] = riskScore,
            ["upstream_engine"] = upstreamEngine,
        });

        return new Dictionary<string, object?>
        {
            ["order_id"] = orderId,
            ["total"] = total,
            ["currency"] = enriched.TryGetValue("currency", out var c) ? c : "USD",
            ["tier"] = tier,
            ["risk_score"] = riskScore,
            ["upstream_engine"] = upstreamEngine,
            ["approved"] = riskScore < 80,
        };
    });

return await runner.RunAsync(args);
