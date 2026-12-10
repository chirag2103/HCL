import json
import os
import time

from botocore.exceptions import ClientError

from .contracts import InvalidInput, execution_name, json_bytes


def error_code(error):
    return error.response["Error"]["Code"]


def read_object(s3, bucket, key, limit=None):
    response = s3.get_object(Bucket=bucket, Key=key)
    with response["Body"] as body:
        if limit is not None and response["ContentLength"] > limit:
            raise InvalidInput(f"{key} exceeds the {limit}-byte limit")
        return body.read()


def decode_json(data):
    try:
        return json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidInput("Invalid JSON document") from error


def get_json(s3, bucket, key, missing_ok=False):
    try:
        return decode_json(read_object(s3, bucket, key, 1024 * 1024))
    except ClientError as error:
        if missing_ok and error_code(error) in {"NoSuchKey", "NotFound", "404"}:
            return None
        raise


def put_immutable(s3, bucket, key, data, content_type):
    for attempt in range(3):
        try:
            s3.put_object(
                Bucket=bucket, Key=key, Body=data, ContentType=content_type, IfNoneMatch="*",
            )
            return True
        except ClientError as error:
            if error_code(error) in {"PreconditionFailed", "412"}:
                if read_object(s3, bucket, key) != data:
                    raise InvalidInput(f"Existing object has different bytes: {key}") from error
                return False
            if error_code(error) not in {"ConditionalRequestConflict", "409"} or attempt == 2:
                raise
            time.sleep(0.1 * (attempt + 1))


def start_execution(client, arn, identifier, attempt):
    name = execution_name(identifier, attempt)
    try:
        return client.start_execution(
            stateMachineArn=arn, name=name,
            input=json_bytes({"run_id": identifier, "attempt": attempt}).decode("utf-8"),
        )["executionArn"]
    except ClientError as error:
        if error_code(error) != "ExecutionAlreadyExists":
            raise
        return arn.replace(":stateMachine:", ":execution:") + ":" + name


def log(event, **fields):
    print(json_bytes({"event": event, **fields}).decode("utf-8"))


def metrics(**values):
    log(
        "metrics",
        **values,
        _aws={
            "Timestamp": time.time_ns() // 1_000_000,
            "CloudWatchMetrics": [{
                "Namespace": os.environ["METRIC_NAMESPACE"],
                "Dimensions": [[]],
                "Metrics": [
                    {"Name": key, "Unit": "Milliseconds" if key.endswith("Ms") else "Count"}
                    for key in values
                ],
            }],
        },
    )

