import argparse
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from .awsio import decode_json, error_code, put_immutable, start_execution
from .batches import prepare
from .contracts import (
    MAX_SHARD_BYTES, InvalidInput, execution_name, json_bytes, manifest_files, run_id, sha256,
)
from .fixture import write_fixture
from .query import Athena, QueryFailed, active_queries
from .runs import RunStore, now_ms
from .sql import bootstrap, literal


TOTALS = """SELECT count(*) AS fact_rows, count_if(has_order) AS orders,
sum(expected_total) AS gmv, sum(paid_total) AS paid_total,
sum(CASE WHEN has_order THEN paid_total ELSE decimal '0.00' END) AS order_paid_total
FROM fact_order_reconciliation"""


class Project:
    def __init__(self, args):
        self.session = boto3.Session(profile_name=args.profile, region_name=args.region)
        stack = self.client("cloudformation").describe_stacks(StackName=args.stack)["Stacks"][0]
        self.outputs = {item["OutputKey"]: item["OutputValue"] for item in stack["Outputs"]}
        self.bucket = self.outputs["LakeBucket"]
        self.workflow = self.outputs["WorkflowArn"]

    def client(self, service):
        return self.session.client(service)

    def store(self):
        return RunStore(self.client("dynamodb"), self.outputs["RunTableName"])

    def athena(self, analyst=False):
        key = "AnalystWorkGroup" if analyst else "AthenaWorkGroup"
        return Athena(self.client("athena"), self.outputs[key], self.outputs["DatabaseName"])


def read_json(path):
    return decode_json(path.read_bytes())


def upload(project, args):
    identifier = run_id(args.run_id)
    local = read_json(args.batch_dir / "batch.json")
    payloads, files = {}, []
    for file in local["files"]:
        entity, file_id = file["entity"], file["file_id"]
        expected_path = f"{entity}/{file_id}.csv"
        if file["path"] != expected_path:
            raise InvalidInput("Local batch must use the canonical source paths")
        key = f"bronze/{identifier}/{expected_path}"
        files.append({
            "key": key, "entity": entity, "file_id": file_id,
            "rows": file["rows"], "sha256": file["sha256"],
        })
    manifest = {
        "schema_version": 1, "run_id": identifier, "batch": local["batch"],
        "after_run": args.after_run, "files": files,
    }
    manifest_files(manifest, identifier)
    for source, file in zip(local["files"], files, strict=True):
        data = (args.batch_dir / source["path"]).read_bytes()
        if len(data) > MAX_SHARD_BYTES or sha256(data) != file["sha256"]:
            raise InvalidInput(f"Local file has changed since preparation: {source['path']}")
        payloads[file["key"]] = data
    s3 = project.client("s3")
    for key, data in payloads.items():
        put_immutable(s3, project.bucket, key, data, "text/csv")
    key = f"bronze/{identifier}/manifest.json"
    put_immutable(s3, project.bucket, key, json_bytes(manifest), "application/json")
    return {"run_id": identifier, "manifest": key, "files": len(files)}


def execution_status(project, identifier, attempt):
    service = project.client("stepfunctions")
    arn = project.workflow.replace(":stateMachine:", ":execution:") + ":" + execution_name(
        identifier, attempt,
    )
    try:
        return service.describe_execution(executionArn=arn)["status"]
    except ClientError as error:
        if error_code(error) == "ExecutionDoesNotExist":
            return None
        raise


def status(project, identifier, wait):
    identifier = run_id(identifier)
    store = project.store()
    deadline = time.monotonic() + 1900
    while True:
        item = store.get(identifier) or {"run_id": identifier, "status": "WAITING_FOR_EVENT", "attempt": 1}
        if item["status"] not in {"SUCCEEDED", "FAILED"}:
            execution = execution_status(project, identifier, int(item["attempt"]))
            if execution in {"FAILED", "TIMED_OUT", "ABORTED"}:
                item["execution_status"] = execution
                item["status"] = "FAILED"
        if not wait or item["status"] in {"SUCCEEDED", "FAILED"}:
            return {key: value for key, value in item.items() if key not in {"pk", "files"}}
        if time.monotonic() >= deadline:
            raise InvalidInput(f"Timed out waiting for {identifier}")
        time.sleep(3)


def resume(project, identifier):
    identifier = run_id(identifier)
    store = project.store()
    item = store.get(identifier)
    if item is None or item["status"] == "SUCCEEDED":
        raise InvalidInput("Resume requires a previously queued or failed run")
    attempt = int(item["attempt"])
    execution = execution_status(project, identifier, attempt)
    if execution == "RUNNING":
        raise InvalidInput("The previous workflow execution is still running")
    if execution == "SUCCEEDED":
        raise InvalidInput("The previous workflow execution already succeeded")
    if execution is None and item["status"] == "QUEUED":
        next_attempt = attempt
    else:
        running = list(active_queries(
            project.client("athena"), project.outputs["AthenaWorkGroup"], int(item["started_ms"]),
        ))
        if running:
            raise InvalidInput("Earlier Athena queries are still active: " + ", ".join(running))
        next_attempt = attempt + 1
        # Reserve the next name before calling Step Functions. A retry can start
        # the same reserved execution if the request failed after the update.
        store.update(
            identifier, attempt, expected_status=item["status"],
            attempt=next_attempt, status="QUEUED", started_ms=now_ms(),
            queries={}, phase="resume", last_error="",
        )
    return {
        "run_id": identifier, "attempt": next_attempt,
        "execution_arn": start_execution(
            project.client("stepfunctions"), project.workflow, identifier, next_attempt,
        ),
    }


def report(project, args):
    identifier = run_id(args.run_id)
    run = status(project, identifier, False)
    if run["status"] != "SUCCEEDED":
        raise InvalidInput(f"{identifier} is {run['status']}. Reports require a successful run.")
    athena = project.athena()
    reports = {
        "totals": TOTALS,
        "statuses": """SELECT reconciliation_status, count(*) AS orders
                        FROM fact_order_reconciliation GROUP BY 1 ORDER BY 1""",
        "monthly_kpis": """SELECT * FROM agg_state_monthly_kpis
                            ORDER BY purchase_year, purchase_month, customer_state""",
        "payment_methods": "SELECT * FROM vw_payment_method_breakdown ORDER BY payment_type",
        "quarantine": f"""SELECT entity, file_id, record_number, error_reason FROM vw_quarantine
                         WHERE run_id = {literal(identifier)}
                         ORDER BY entity, file_id, record_number""",
    }
    audit = read_json(args.audit) if args.audit else {}
    pending = audit.get("pending_demo_orders", {})
    if pending:
        ids = ", ".join(literal(value) for value in pending)
        reports["cohort"] = f"""SELECT order_id, reconciliation_status, expected_total, paid_total
                               FROM fact_order_reconciliation WHERE order_id IN ({ids})
                               ORDER BY order_id"""
    outputs = {name: athena.run(query) for name, query in reports.items()}
    if args.phase:
        actual = {
            row["order_id"]: row["reconciliation_status"]
            for row in outputs.get("cohort", {}).get("rows", [])
        }
        expected = dict.fromkeys(pending, "UNPAID_PENDING") if args.phase == "batch1" else pending
        if expected != actual:
            raise InvalidInput(f"Demo cohort differed from expected {args.phase} statuses: {actual}")
        if args.phase == "batch2":
            rejects = {
                (row["entity"], row["file_id"], int(row["record_number"])): row["error_reason"]
                for row in outputs["quarantine"]["rows"]
            }
            for row in audit.get("injected_invalid", []):
                key = (row["entity"], row["file_id"], row["record_number"])
                if rejects.get(key) != row["error_reason"]:
                    raise InvalidInput(f"Injected row missing from quarantine: {key}")
    return {"run_id": identifier, "run": run, "queries": outputs}


def check_replay(before, after):
    sections = ("totals", "statuses", "monthly_kpis", "payment_methods")
    for section in sections:
        if before["queries"][section]["rows"] != after["queries"][section]["rows"]:
            raise InvalidInput(f"Replay changed {section}")
    return {"identical": list(sections), "runs": [before["run_id"], after["run_id"]]}


def prune(project, args):
    if not 1 <= args.month <= 12 or not 1900 <= args.year <= 2200:
        raise InvalidInput("Choose a valid purchase year and month")
    athena = project.athena()
    full = athena.run(TOTALS)
    month = athena.run(TOTALS + f" WHERE purchase_year = {args.year} AND purchase_month = {args.month}")
    baseline = full["bytes_scanned"]
    reduction = round(100 * (baseline - month["bytes_scanned"]) / baseline, 2) if baseline else None
    return {
        "period": f"{args.year:04}-{args.month:02}", "all_months": full,
        "single_month": month, "reduction_pct": reduction,
        "target_met": reduction is not None and reduction >= 50,
    }


def probe(project, identifier):
    key = f"bronze/{run_id(identifier)}/payments/part-9999.csv"
    put_immutable(project.client("s3"), project.bucket, key, b"broken_header\npoison\n", "text/csv")
    return {"source_key": key, "expected": "DLQ after SQS redrive"}


def dlq(project):
    result = project.client("sqs").get_queue_attributes(
        QueueUrl=project.outputs["DeadLetterQueueUrl"],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )
    return result["Attributes"]


def parser():
    root = argparse.ArgumentParser(prog="python -m chronosledger")
    root.add_argument("--stack", default="chronosledger-dev")
    root.add_argument("--profile")
    root.add_argument("--region")
    cmds = root.add_subparsers(dest="command", required=True)

    build = cmds.add_parser("prepare")
    build.add_argument("--input", required=True, type=Path)
    build.add_argument("--output", required=True, type=Path)
    build.add_argument("--seed", default=42, type=int)
    cmds.add_parser("fixture").add_argument("--output", required=True, type=Path)
    cmds.add_parser("bootstrap")

    send = cmds.add_parser("upload")
    send.add_argument("--batch-dir", required=True, type=Path)
    send.add_argument("--run-id", required=True)
    send.add_argument("--after-run")
    for name in ("status", "resume", "probe", "report"):
        sub = cmds.add_parser(name)
        sub.add_argument("--run-id", required=True)
        if name == "status":
            sub.add_argument("--wait", action="store_true")
        if name == "report":
            sub.add_argument("--audit", type=Path)
            sub.add_argument("--phase", choices=("batch1", "batch2"))
            sub.add_argument("--out", type=Path)
    cmds.add_parser("dlq")
    replay = cmds.add_parser("check-replay")
    replay.add_argument("--before", required=True, type=Path)
    replay.add_argument("--after", required=True, type=Path)
    pruning = cmds.add_parser("pruning")
    pruning.add_argument("--year", default=2018, type=int)
    pruning.add_argument("--month", default=1, type=int)
    pruning.add_argument("--out", type=Path)
    return root


def execute(args):
    action = args.command
    if action == "prepare":
        return prepare(args.input, args.output, args.seed)
    if action == "fixture":
        return write_fixture(args.output)
    if action == "check-replay":
        return check_replay(read_json(args.before), read_json(args.after))
    project = Project(args)
    if action == "bootstrap":
        athena = project.athena()
        return [athena.run(statement, results=False) for statement in bootstrap(project.bucket)]
    if action == "upload":
        return upload(project, args)
    if action == "status":
        return status(project, args.run_id, args.wait)
    if action == "resume":
        return resume(project, args.run_id)
    if action == "report":
        return report(project, args)
    if action == "pruning":
        return prune(project, args)
    if action == "probe":
        return probe(project, args.run_id)
    if action == "dlq":
        return dlq(project)
    raise ValueError(f"Unknown command: {action}")


def json_default(value):
    if isinstance(value, Decimal) and value == value.to_integral_value():
        return int(value)
    raise TypeError(f"Cannot encode {type(value).__name__}")


def main():
    args = parser().parse_args()
    try:
        result = execute(args)
        rendered = json.dumps(result, indent=2, ensure_ascii=False, default=json_default)
        output = getattr(args, "out", None)
        if output:
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(rendered + "\n", encoding="utf-8")
        print(rendered)
        if (args.command == "status" and result["status"] == "FAILED") or (
            args.command == "pruning" and not result["target_met"]
        ):
            return 1
        return 0
    except (InvalidInput, QueryFailed, ClientError, BotoCoreError, OSError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
