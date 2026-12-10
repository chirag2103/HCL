import io
import json
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from chronosledger import control, ingest
from chronosledger.__main__ import resume
from chronosledger.contracts import InvalidInput, json_bytes, receipt_key, sha256


class S3Memory:
    def __init__(self):
        self.objects = {}
        self.writes = []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        data = self.objects[Key]
        return {"ContentLength": len(data), "Body": io.BytesIO(data)}

    def put_object(self, Bucket, Key, Body, ContentType, IfNoneMatch):
        assert IfNoneMatch == "*"
        if Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = Body
        self.writes.append(Key)


def test_receipt_means_outputs_are_durable_and_retriable(monkeypatch):
    monkeypatch.setenv("METRIC_NAMESPACE", "test")
    s3 = S3Memory()
    identifier, entity, file_id = "batch-1", "payments", "part-0001"
    source = f"bronze/{identifier}/{entity}/{file_id}.csv"
    data = (
        b"order_id,payment_sequential,payment_type,payment_installments,payment_value\n"
        b"paid,1,credit_card,1,5.00\ninvalid,1,credit_card,1,0\n"
    )
    s3.objects[source] = data
    file = {"key": source, "entity": entity, "file_id": file_id, "rows": 2, "sha256": sha256(data)}
    assert control.file_receipts(s3, "lake", identifier, [file]) == []
    ingest.process_file(s3, "lake", source, identifier, entity, file_id)
    assert s3.writes == [
        f"staging/{entity}/run_id={identifier}/file_id={file_id}/data.jsonl",
        f"quarantine/{entity}/run_id={identifier}/file_id={file_id}/data.jsonl",
        receipt_key(identifier, entity, file_id),
    ]
    ingest.process_file(s3, "lake", source, identifier, entity, file_id)
    receipt, = control.file_receipts(s3, "lake", identifier, [file])
    assert len(s3.writes) == 3
    assert (receipt["accepted"], receipt["quarantined"]) == (1, 1)
    with pytest.raises(InvalidInput, match="agree with manifest"):
        control.file_receipts(s3, "lake", identifier, [dict(file, rows=4)])


def test_poison_message_fails_independently_and_shortens_visibility(monkeypatch):
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    monkeypatch.setenv("QUEUE_URL", "queue")
    s3 = S3Memory()
    poison = "bronze/probe/payments/part-9999.csv"
    s3.objects[poison] = b"wrong_header\nwrong_value\n"
    changes = []
    sqs = SimpleNamespace(change_message_visibility=lambda **kwargs: changes.append(kwargs))
    monkeypatch.setattr(ingest.boto3, "client", lambda service: {"s3": s3, "sqs": sqs}[service])
    poisoned_event = {
        "Records": [{
            "eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
            "s3": {"bucket": {"name": "lake"}, "object": {"key": poison}},
        }],
    }
    event = {"Records": [
        {"messageId": "good", "receiptHandle": "ok", "body": json.dumps({"Event": "s3:TestEvent"})},
        {"messageId": "bad", "receiptHandle": "bad-handle", "body": json_bytes(poisoned_event)},
    ]}
    assert ingest.handler(event, None) == {"batchItemFailures": [{"itemIdentifier": "bad"}]}
    assert changes == [{"QueueUrl": "queue", "ReceiptHandle": "bad-handle", "VisibilityTimeout": 5}]
    assert not s3.writes


def test_resume_reserves_new_attempt_and_reuses_it_after_interruption(monkeypatch):
    from chronosledger import __main__ as cli

    item = {"run_id": "failed-run", "status": "FAILED", "attempt": 1, "started_ms": 1000}
    updates = []

    def update(identifier, previous_attempt, expected_status, **fields):
        assert (identifier, previous_attempt, expected_status) == ("failed-run", 1, "FAILED")
        updates.append(fields)
        item.update(fields)

    project = SimpleNamespace(
        store=lambda: SimpleNamespace(get=lambda _: item, update=update),
        outputs={"AthenaWorkGroup": "warehouse"},
        client=lambda service: service,
        workflow="workflow",
    )
    monkeypatch.setattr(cli, "execution_status", lambda p, i, a: "FAILED" if a == 1 else None)
    monkeypatch.setattr(cli, "active_queries", lambda *args: [])
    def interrupted(*_):
        raise ConnectionError

    monkeypatch.setattr(cli, "start_execution", interrupted)
    with pytest.raises(ConnectionError):
        resume(project, "failed-run")
    assert len(updates) == 1 and item["attempt"] == 2 and item["status"] == "QUEUED"
    monkeypatch.setattr(cli, "start_execution", lambda *args: "attempt-two")
    assert resume(project, "failed-run")["execution_arn"] == "attempt-two"
    assert len(updates) == 1
