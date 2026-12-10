import time

from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.exceptions import ClientError

from .awsio import error_code


LOCK = "warehouse"
_serialize = TypeSerializer().serialize
_deserialize = TypeDeserializer().deserialize


def attributes(mapping):
    return {key: _serialize(value) for key, value in mapping.items()}


def now_ms():
    return time.time_ns() // 1_000_000


class RunStore:
    def __init__(self, dynamodb, table_name):
        self.db = dynamodb
        self.table = table_name

    def get(self, identifier):
        response = self.db.get_item(
            TableName=self.table, Key=attributes({"pk": f"run#{identifier}"}), ConsistentRead=True,
        )
        item = response.get("Item")
        return {key: _deserialize(value) for key, value in item.items()} if item else None

    def enqueue(self, identifier, batch):
        item = {
            "pk": f"run#{identifier}", "run_id": identifier, "batch": batch,
            "attempt": 1, "status": "QUEUED", "started_ms": now_ms(),
        }
        try:
            self.db.put_item(
                TableName=self.table, Item=attributes(item),
                ConditionExpression="attribute_not_exists(pk)",
            )
        except ClientError as error:
            if error_code(error) != "ConditionalCheckFailedException":
                raise
        return self.get(identifier)

    def claim(self, identifier, attempt, files, counts):
        # The run and lock change together. A timed-out or failed writer keeps ownership
        # until that exact run has been recovered and both gold statements have finished.
        try:
            self.db.transact_write_items(TransactItems=[
                {"Put": {
                    "TableName": self.table, "Item": attributes({"pk": LOCK, "owner": identifier}),
                    "ConditionExpression": "attribute_not_exists(pk) OR #owner = :owner",
                    "ExpressionAttributeNames": {"#owner": "owner"},
                    "ExpressionAttributeValues": attributes({":owner": identifier}),
                }},
                {"Update": {
                    "TableName": self.table, "Key": attributes({"pk": f"run#{identifier}"}),
                    "UpdateExpression": (
                        "SET #status = :running, #files = :files, #counts = :counts, #phase = :phase"
                    ),
                    "ConditionExpression": "#attempt = :attempt AND #status = :queued",
                    "ExpressionAttributeNames": {
                        "#attempt": "attempt", "#status": "status", "#files": "files",
                        "#counts": "counts", "#phase": "phase",
                    },
                    "ExpressionAttributeValues": attributes({
                        ":attempt": attempt, ":running": "RUNNING", ":queued": "QUEUED",
                        ":files": files, ":counts": counts, ":phase": "warehouse",
                    }),
                }},
            ])
        except ClientError as error:
            if error_code(error) != "TransactionCanceledException":
                raise
            reasons = error.response.get("CancellationReasons", [])
            if any(
                reason.get("Code") not in {"None", "ConditionalCheckFailed", "TransactionConflict"}
                for reason in reasons
            ):
                raise
            item = self.get(identifier)
            return item["status"] == "RUNNING" and item["attempt"] == attempt
        return True

    def update(self, identifier, current_attempt, *, expected_status=None, **fields):
        names = {f"#n{i}": key for i, key in enumerate(fields)}
        values = {f":v{i}": value for i, value in enumerate(fields.values())}
        condition = "#current_attempt = :attempt"
        names["#current_attempt"] = "attempt"
        values[":attempt"] = current_attempt
        if expected_status:
            condition += " AND #expected_status = :expected"
            names["#expected_status"] = "status"
            values[":expected"] = expected_status
        self.db.update_item(
            TableName=self.table, Key=attributes({"pk": f"run#{identifier}"}),
            UpdateExpression="SET " + ", ".join(f"#n{i} = :v{i}" for i in range(len(fields))),
            ConditionExpression=condition,
            ExpressionAttributeNames=names, ExpressionAttributeValues=attributes(values),
        )

    def succeed(self, identifier, attempt):
        try:
            self.db.transact_write_items(TransactItems=[
                {"Delete": {
                    "TableName": self.table, "Key": attributes({"pk": LOCK}),
                    "ConditionExpression": "#owner = :owner",
                    "ExpressionAttributeNames": {"#owner": "owner"},
                    "ExpressionAttributeValues": attributes({":owner": identifier}),
                }},
                {"Update": {
                    "TableName": self.table, "Key": attributes({"pk": f"run#{identifier}"}),
                    "UpdateExpression": "SET #status = :done, #phase = :done, ended_ms = :ended",
                    "ConditionExpression": "#attempt = :attempt AND #status = :running",
                    "ExpressionAttributeNames": {
                        "#attempt": "attempt", "#status": "status", "#phase": "phase",
                    },
                    "ExpressionAttributeValues": attributes({
                        ":done": "SUCCEEDED", ":ended": now_ms(), ":attempt": attempt,
                        ":running": "RUNNING",
                    }),
                }},
            ])
        except ClientError as error:
            item = self.get(identifier)
            if item and item["status"] == "SUCCEEDED" and item["attempt"] == attempt:
                return
            raise error
