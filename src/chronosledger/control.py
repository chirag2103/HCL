import os

import boto3

from .awsio import get_json, log, metrics
from .contracts import InvalidInput, json_bytes, manifest_files, receipt_key, run_id, sha256
from .runs import RunStore, now_ms
from .sql import make_query, planned_steps


def file_receipts(s3, bucket, identifier, files):
    ready = []
    for file in files:
        key = receipt_key(identifier, file["entity"], file["file_id"])
        receipt = get_json(s3, bucket, key, missing_ok=True)
        if receipt is None:
            continue
        if (
            receipt.get("source_key") != file["key"]
            or receipt.get("sha256") != file["sha256"]
            or receipt.get("rows") != file["rows"]
            or receipt["accepted"] + receipt["quarantined"] != file["rows"]
        ):
            raise InvalidInput(f"Receipt does not agree with manifest: {file['key']}")
        ready.append({**file, **receipt})
    return ready


def check(store, identifier, attempt, bucket):
    s3 = boto3.client("s3")
    manifest = get_json(s3, bucket, f"bronze/{identifier}/manifest.json")
    files = manifest_files(manifest, identifier)
    item = store.get(identifier) or store.enqueue(identifier, manifest["batch"])
    if item["attempt"] != attempt or item["status"] not in {"QUEUED", "RUNNING"}:
        raise InvalidInput("This execution no longer owns a queued or running attempt")
    if item["status"] == "RUNNING":
        return {"ready": True, "steps": list(planned_steps(item["files"]))}
    if manifest["batch"] == 2:
        predecessor = store.get(manifest["after_run"])
        if predecessor is None or predecessor["status"] in {"QUEUED", "RUNNING"}:
            return {"ready": False, "reason": "Waiting for prerequisite run"}
        if predecessor["status"] != "SUCCEEDED":
            raise InvalidInput("Prerequisite run failed")
    ready = file_receipts(s3, bucket, identifier, files)
    if len(ready) != len(files):
        return {"ready": False, "reason": f"Received {len(ready)} of {len(files)} files"}
    counts = {name: sum(file[name] for file in ready) for name in ("rows", "accepted", "quarantined")}
    if not store.claim(identifier, attempt, ready, counts):
        return {"ready": False, "reason": "Waiting for the warehouse writer"}
    log("batch_validated", run_id=identifier, attempt=attempt, **counts)
    return {"ready": True, "steps": list(planned_steps(ready))}


def query_progress(store, item, event):
    identifier = item["run_id"]
    step, query_id = event["step"], event["query_id"]
    queries = item.get("queries", {})
    details = {"query_id": query_id, "state": event["state"]}
    if "execution" in event:
        details["bytes_scanned"] = event["execution"].get("Statistics", {}).get("DataScannedInBytes", 0)
    if "status" in event:
        details["failure_reason"] = event["status"].get("StateChangeReason", "")
    queries[step] = details
    store.update(
        identifier, event["attempt"], expected_status="RUNNING", queries=queries, phase=step,
    )
    log("athena_query", run_id=identifier, step=step, **details)
    if step == "duplicate_audit" and event["state"] == "SUCCEEDED":
        rows = boto3.client("athena").get_query_results(QueryExecutionId=query_id)
        for row in rows["ResultSet"]["Rows"][1:]:
            entity, repeated, conflicting = [value.get("VarCharValue", "0") for value in row["Data"]]
            log("duplicate_audit", run_id=identifier, entity=entity,
                repeated_keys=int(repeated), conflicting_rows=int(conflicting))


def handler(event, _context):
    action = event["action"]
    identifier, attempt = run_id(event["run_id"]), event["attempt"]
    bucket = os.environ["LAKE_BUCKET"]
    store = RunStore(boto3.client("dynamodb"), os.environ["RUN_TABLE"])
    if action == "check":
        return check(store, identifier, attempt, bucket)
    item = store.get(identifier)
    if action == "fail":
        error = json_bytes(event["failure"]).decode("utf-8")[:2000]
        if item and item["attempt"] == attempt and item["status"] in {"QUEUED", "RUNNING"}:
            store.update(
                identifier, attempt, expected_status=item["status"], status="FAILED",
                last_error=error, ended_ms=now_ms(),
            )
        log("batch_failed", run_id=identifier, attempt=attempt, error=error)
        return {"status": "FAILED"}
    if not item or item["attempt"] != attempt:
        raise InvalidInput("This execution no longer owns the run")
    if action == "succeed":
        if item["status"] != "SUCCEEDED":
            duration = now_ms() - int(item["started_ms"])
            store.succeed(identifier, attempt)
            log("batch_succeeded", run_id=identifier, attempt=attempt, duration_ms=duration)
            metrics(BatchDurationMs=duration)
        return {"status": "SUCCEEDED"}
    if item["status"] != "RUNNING":
        raise InvalidInput("Expected a running warehouse write")
    if action == "query":
        step = event["step"]
        return {
            "sql": make_query(step, identifier, bucket, item["files"]),
            "request_token": sha256(json_bytes([identifier, attempt, step])),
        }
    if action == "progress":
        query_progress(store, item, event)
        return {}
    raise InvalidInput(f"Unknown workflow action: {action}")
