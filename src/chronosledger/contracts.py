import hashlib
import json
import re
from dataclasses import dataclass


MAX_SHARD_BYTES = 2 * 1024 * 1024
MAX_FILES = 100
RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,59}")
PART = re.compile(r"part-[0-9]{4}")
SHA256 = re.compile(r"[0-9a-f]{64}")


class InvalidInput(ValueError):
    """An input that cannot succeed by retrying it unchanged."""


@dataclass(frozen=True)
class Entity:
    source: str
    key: tuple[str, ...]
    columns: dict[str, str]
    required_values: tuple[str, ...] = ()


ENTITIES = {
    "orders": Entity("olist_orders_dataset.csv", ("order_id",), {
        "order_id": "string",
        "customer_id": "string",
        "order_status": "string",
        "order_purchase_timestamp": "timestamp",
        "order_approved_at": "timestamp",
        "order_delivered_customer_date": "timestamp",
        "order_estimated_delivery_date": "timestamp",
    }, ("order_purchase_timestamp",)),
    "items": Entity("olist_order_items_dataset.csv", ("order_id", "order_item_id"), {
        "order_id": "string",
        "order_item_id": "int",
        "product_id": "string",
        "seller_id": "string",
        "price": "decimal(18,2)",
        "freight_value": "decimal(18,2)",
    }, ("price", "freight_value")),
    "payments": Entity(
        "olist_order_payments_dataset.csv", ("order_id", "payment_sequential"), {
            "order_id": "string",
            "payment_sequential": "int",
            "payment_type": "string",
            "payment_installments": "int",
            "payment_value": "decimal(18,2)",
        }, ("payment_value",),
    ),
    "customers": Entity("olist_customers_dataset.csv", ("customer_id",), {
        "customer_id": "string",
        "customer_unique_id": "string",
        "customer_city": "string",
        "customer_state": "string",
    }),
}


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def run_id(value):
    if not isinstance(value, str) or not RUN_ID.fullmatch(value):
        raise InvalidInput("Run ID must be 1–60 lowercase letters, digits, or hyphens")
    return value


def bronze_path(key):
    parts = key.split("/")
    if len(parts) < 3 or parts[0] != "bronze":
        raise InvalidInput("Object is outside the bronze input layout")
    identifier = run_id(parts[1])
    if len(parts) == 3 and parts[2] == "manifest.json":
        return identifier, None, None
    if len(parts) == 4 and parts[2] in ENTITIES and parts[3].endswith(".csv"):
        file_id = parts[3][:-4]
        if PART.fullmatch(file_id):
            return identifier, parts[2], file_id
    raise InvalidInput("Object is outside the bronze input layout")


def manifest_files(manifest, expected_run):
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise InvalidInput("Expected a schema-version 1 manifest")
    if run_id(manifest.get("run_id")) != expected_run:
        raise InvalidInput("Manifest run ID differs from its object key")
    batch = manifest.get("batch")
    if type(batch) is not int or batch not in (1, 2):
        raise InvalidInput("Batch must be 1 or 2")
    after = manifest.get("after_run")
    if batch == 2:
        if run_id(after) == expected_run:
            raise InvalidInput("A run cannot depend on itself")
    elif after is not None:
        raise InvalidInput("Batch 1 cannot have a prerequisite")
    files = manifest.get("files")
    if not isinstance(files, list) or not 1 <= len(files) <= MAX_FILES:
        raise InvalidInput(f"Manifest must declare 1–{MAX_FILES} files")
    seen = set()
    for file in files:
        if not isinstance(file, dict):
            raise InvalidInput("Manifest file entry must be an object")
        key = file.get("key")
        if not isinstance(key, str):
            raise InvalidInput("Manifest file key must be a string")
        identifier, entity, file_id = bronze_path(key)
        if identifier != expected_run or entity is None or entity != file.get("entity"):
            raise InvalidInput("Manifest file key, entity, and run must agree")
        if file_id != file.get("file_id") or key in seen:
            raise InvalidInput("Manifest must declare each canonical file ID once per entity")
        digest, count = file.get("sha256"), file.get("rows")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise InvalidInput("Manifest file requires a SHA-256 digest")
        if type(count) is not int or count < 0:
            raise InvalidInput("Manifest file row count must be a nonnegative integer")
        seen.add(key)
    return files


def file_prefix(zone, entity, identifier, file_id):
    return f"{zone}/{entity}/run_id={identifier}/file_id={file_id}/"


def receipt_key(identifier, entity, file_id):
    return f"control/receipts/{identifier}/{entity}/{file_id}.json"


def execution_name(identifier, attempt):
    return f"{run_id(identifier)}-a{attempt}"
