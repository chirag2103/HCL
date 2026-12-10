import os
import time
from urllib.parse import unquote_plus

import boto3

from .awsio import decode_json, get_json, log, metrics, put_immutable, read_object, start_execution
from .contracts import (
    MAX_SHARD_BYTES, InvalidInput, bronze_path, file_prefix, json_bytes, manifest_files,
    receipt_key, sha256,
)
from .validation import classify_csv


def read_event(body, bucket):
    event = decode_json(body)
    if not isinstance(event, dict):
        raise InvalidInput("Expected an S3 event object")
    if event.get("Event") == "s3:TestEvent":
        return []
    try:
        records = event["Records"]
        if not isinstance(records, list) or not records:
            raise ValueError
        keys = []
        for record in records:
            if record["eventSource"] != "aws:s3" or not record["eventName"].startswith(
                "ObjectCreated:"
            ):
                raise ValueError
            if record["s3"]["bucket"]["name"] != bucket:
                raise ValueError
            keys.append(unquote_plus(record["s3"]["object"]["key"]))
        return keys
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        raise InvalidInput("Expected ObjectCreated notifications from the project bucket") from error


def process_file(s3, bucket, key, identifier, entity, file_id):
    started = time.monotonic()
    receipt = receipt_key(identifier, entity, file_id)
    if get_json(s3, bucket, receipt, missing_ok=True) is not None:
        log("file_redelivery", run_id=identifier, source_key=key)
        return
    data = read_object(s3, bucket, key, MAX_SHARD_BYTES)
    valid, rejected, counts = classify_csv(data, entity, key)
    for zone, output in (("staging", valid), ("quarantine", rejected)):
        if output:
            path = file_prefix(zone, entity, identifier, file_id) + "data.jsonl"
            put_immutable(s3, bucket, path, output, "application/x-ndjson")
    if put_immutable(s3, bucket, receipt, json_bytes({
        "source_key": key, "sha256": sha256(data), **counts,
    }), "application/json"):
        log("file_processed", run_id=identifier, source_key=key, **counts)
        metrics(
            RowsIngested=counts["rows"], RowsQuarantined=counts["quarantined"],
            FileDurationMs=round((time.monotonic() - started) * 1000),
        )


def handler(event, _context):
    bucket = os.environ["LAKE_BUCKET"]
    s3 = boto3.client("s3")
    failed = []
    for message in event["Records"]:
        try:
            for key in read_event(message["body"], bucket):
                identifier, entity, file_id = bronze_path(key)
                if entity:
                    process_file(s3, bucket, key, identifier, entity, file_id)
                else:
                    manifest_files(get_json(s3, bucket, key), identifier)
                    arn = start_execution(
                        boto3.client("stepfunctions"), os.environ["WORKFLOW_ARN"], identifier, 1,
                    )
                    log("manifest_received", run_id=identifier, execution_arn=arn)
        except Exception as error:
            message_id = message["messageId"]
            failed.append({"itemIdentifier": message_id})
            log("ingestion_failure", message_id=message_id, error=str(error))
            if isinstance(error, InvalidInput):
                try:
                    boto3.client("sqs").change_message_visibility(
                        QueueUrl=os.environ["QUEUE_URL"], ReceiptHandle=message["receiptHandle"],
                        VisibilityTimeout=5,
                    )
                except Exception as visibility_error:
                    log("visibility_change_failed", message_id=message_id, error=str(visibility_error))
    return {"batchItemFailures": failed}
