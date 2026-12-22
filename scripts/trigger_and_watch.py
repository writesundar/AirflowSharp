#!/usr/bin/env python3
"""Trigger a DAG via Airflow 3.4 REST API and display live task states, XComs, and code preview."""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request

BASE = "http://localhost:8080"


def api(method: str, path: str, token: str | None = None, payload: dict | None = None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(f"{BASE}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dag-id", default="csharp_stub_demo")
    args = parser.parse_args()
    dag_id = args.dag_id

    tok = api("GET", "/auth/token")["access_token"]

    # Ensure DAG is unpaused
    api("PATCH", f"/api/v2/dags/{dag_id}", token=tok, payload={"is_paused": False})

    # Fetch tasks for display order
    tasks_resp = api("GET", f"/api/v2/dags/{dag_id}/tasks", token=tok)
    task_ids = [t["task_id"] for t in tasks_resp.get("tasks", [])]

    dr = api("POST", f"/api/v2/dags/{dag_id}/dagRuns", token=tok, payload={"logical_date": None})
    run_id = dr["dag_run_id"]
    print(f"Triggered DAG '{dag_id}' run: {run_id}", flush=True)

    encoded_run = urllib.parse.quote(run_id, safe="")
    by_id: dict[str, dict] = {}

    for tick in range(45):
        time.sleep(2)
        tis = api("GET", f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run}/taskInstances", token=tok)["task_instances"]
        by_id = {t["task_id"]: t for t in tis}
        summary = " | ".join(
            f"{tid}[{by_id[tid]['queue']}]={by_id[tid]['state']}" for tid in task_ids if tid in by_id
        )
        print(f"[{(tick + 1) * 2:2d}s] {summary}", flush=True)
        if tis and all(t["state"] in ("success", "failed", "upstream_failed", "skipped") for t in tis):
            break

    print("\n=== XComs ===", flush=True)
    for tid in task_ids:
        xcoms = api(
            "GET",
            f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run}/taskInstances/{tid}/xcomEntries",
            token=tok,
        )["xcom_entries"]
        for x in xcoms:
            detail = api(
                "GET",
                f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run}/taskInstances/{tid}/xcomEntries/{x['key']}",
                token=tok,
            )
            print(f"  {tid}.{x['key']} = {detail.get('value')}", flush=True)

    final_ok = bool(task_ids) and all(by_id.get(tid, {}).get("state") == "success" for tid in task_ids)
    print(f"\nOverall result: {'SUCCESS' if final_ok else 'FAILED'}", flush=True)
    return 0 if final_ok else 1


if __name__ == "__main__":
    sys.exit(main())
