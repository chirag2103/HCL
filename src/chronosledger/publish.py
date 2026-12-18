import json
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from .awsio import error_code, get_json, log, metrics, put_immutable
from .contracts import InvalidInput, json_bytes, run_id
from .query import Athena
from .runs import RunStore
from .sql import literal


AGGREGATES = {
    "statuses": """SELECT reconciliation_status, count(*) AS records
                   FROM fact_order_reconciliation GROUP BY 1 ORDER BY 1""",
    "monthly": """SELECT purchase_year, purchase_month, customer_state, total_orders,
                  gmv, paid_total, unique_customers, mismatch_rate_pct, late_delivery_rate_pct
                  FROM agg_state_monthly_kpis ORDER BY 1, 2, 3""",
    "payments": """SELECT payment_type, transaction_count, total_payment_value
                   FROM vw_payment_method_breakdown ORDER BY 1""",
    "totals": """SELECT count_if(has_order) AS orders, sum(expected_total) AS gmv,
                  sum(IF(has_order, paid_total, 0)) AS paid_total FROM fact_order_reconciliation""",
}


def snapshot_key(identifier, attempt):
    return f"control/dashboard/{identifier}/attempt-{attempt}.json"


def capture(s3, lake, store, item):
    identifier, attempt = item["run_id"], int(item["attempt"])
    key = snapshot_key(identifier, attempt)
    if get_json(s3, lake, key, missing_ok=True) is not None:
        return
    athena = Athena(boto3.client("athena"), os.environ["WORKGROUP"], os.environ["DATABASE"])
    queries = {**AGGREGATES, "quarantine": f"""
        SELECT error_reason, count(*) AS records FROM vw_quarantine
        WHERE run_id = {literal(identifier)} GROUP BY 1 ORDER BY 1
    """}
    data = {name: athena.run(query)["rows"] for name, query in queries.items()}
    manifest = get_json(s3, lake, f"bronze/{identifier}/manifest.json")
    baseline = None
    if previous := manifest.get("after_run"):
        predecessor = store.get(previous)
        if predecessor:
            prior = get_json(s3, lake, snapshot_key(previous, int(predecessor["attempt"])), missing_ok=True)
            if prior:
                baseline = prior["baseline"] if prior["batch"] == 2 else prior["data"]["statuses"]
    payload = {
        "schema_version": 1, "run_id": identifier, "batch": int(item["batch"]),
        "counts": {name: int(value) for name, value in item["counts"].items()},
        "baseline": baseline, "data": data,
    }
    put_immutable(s3, lake, key, json_bytes(payload), "application/json")


def promote(s3, bucket, snapshot):
    for _ in range(6):
        try:
            current = s3.get_object(Bucket=bucket, Key="latest.json")
        except ClientError as error:
            if error_code(error) not in {"NoSuchKey", "404"}:
                raise
            condition = {"IfNoneMatch": "*"}
        else:
            with current["Body"] as body:
                existing = json.load(body)
            if (existing["completed_ms"], existing["run_id"]) >= (snapshot["completed_ms"], snapshot["run_id"]):
                return "already_current" if existing["run_id"] == snapshot["run_id"] else "superseded"
            condition = {"IfMatch": current["ETag"]}
        try:
            s3.put_object(Bucket=bucket, Key="latest.json", Body=json_bytes(snapshot),
                          ContentType="application/json", CacheControl="public, max-age=30", **condition)
            return "published"
        except ClientError as error:
            if error_code(error) not in {"PreconditionFailed", "ConditionalRequestConflict", "409", "412"}:
                raise
    raise RuntimeError("Dashboard promotion did not acquire a current object version")


def handler(event, _context):
    identifier, attempt, action = run_id(event["run_id"]), event["attempt"], event["action"]
    store = RunStore(boto3.client("dynamodb"), os.environ["RUN_TABLE"])
    s3 = boto3.client("s3")
    lake = os.environ["LAKE_BUCKET"]
    item = store.get(identifier)
    if not item or item["attempt"] != attempt:
        raise InvalidInput("Unknown dashboard run attempt")
    try:
        if action == "capture" and item["status"] == "RUNNING":
            capture(s3, lake, store, item)
            result = "captured"
        elif action == "promote" and item["status"] == "SUCCEEDED":
            snapshot = get_json(s3, lake, snapshot_key(identifier, attempt), missing_ok=True)
            if snapshot is None:
                if item.get("dashboard_status") == "capture_failed":
                    return {"status": "capture_failed"}
                raise InvalidInput("The completed run has no immutable dashboard snapshot")
            snapshot["completed_ms"] = int(item["ended_ms"])
            snapshot["published_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            result = promote(s3, os.environ["DASHBOARD_BUCKET"], snapshot)
        else:
            raise InvalidInput(f"Cannot {action} a run in state {item['status']}")
    except Exception:
        store.update(identifier, attempt, dashboard_status=f"{action}_failed")
        metrics(DashboardPublicationFailed=1)
        log("dashboard_publication_failed", run_id=identifier, attempt=attempt, action=action)
        raise
    store.update(identifier, attempt, dashboard_status=result)
    return {"status": result}

