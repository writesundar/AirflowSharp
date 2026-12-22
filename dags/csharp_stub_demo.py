"""Python DAG orchestrating C# stub tasks via Airflow 3.4's Task Execution Interface.

Pipeline flow (XCom round-trip across Python and C#):
    generate_order (Python)
        -> csharp_enrich_order (C# @task.stub, queue="csharp")
        -> csharp_score_order  (C# @task.stub, queue="csharp")
        -> summarize_order     (Python)
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="csharp_stub_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["csharp", "multi-language", "task-sdk"],
)
def csharp_stub_demo():
    @task
    def generate_order() -> dict:
        """Create a sample order payload in Python."""
        order = {
            "order_id": "ORD-2026-0042",
            "customer": "Ada Lovelace",
            "subtotal": 250.0,
        }
        print(f"[Python] Generated order: {order}")
        return order

    @task.stub(queue="csharp")
    def csharp_enrich_order(order: dict, tax_rate: float = 0.08) -> dict:
        """Implemented in C# (src/CSharpTasks/Program.cs)."""
        ...

    @task.stub(queue="csharp")
    def csharp_score_order(enriched_order: dict, vip_threshold: float = 100.0) -> dict:
        """Implemented in C# (src/CSharpTasks/Program.cs)."""
        ...

    @task
    def summarize_order(scored: dict) -> str:
        """Consume the C#-computed result back in Python."""
        summary = (
            f"Order {scored['order_id']} | "
            f"Total={scored['total']} {scored['currency']} | "
            f"Tier={scored['tier']} | "
            f"RiskScore={scored['risk_score']} | "
            f"Approved={scored['approved']} | "
            f"Engine={scored['upstream_engine']}"
        )
        print(f"[Python] Final summary from C# pipeline: {summary}")
        return summary

    raw_order = generate_order()
    enriched = csharp_enrich_order(raw_order, tax_rate=0.08)
    scored = csharp_score_order(enriched, vip_threshold=100.0)
    summarize_order(scored)


csharp_stub_demo()
