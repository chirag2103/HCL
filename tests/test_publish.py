import io
import json
from unittest.mock import Mock

from botocore.exceptions import ClientError

from chronosledger import publish
from chronosledger.publish import promote


def s3_error(code, operation):
    return ClientError({"Error": {"Code": code}}, operation)


def object_response(run, completed, etag='"current"'):
    return {
        "Body": io.BytesIO(json.dumps({"run_id": run, "completed_ms": completed}).encode()),
        "ETag": etag,
    }


def test_first_snapshot_is_created_conditionally():
    s3 = Mock()
    s3.get_object.side_effect = s3_error("NoSuchKey", "GetObject")
    assert promote(s3, "web", {"run_id": "batch1", "completed_ms": 10}) == "published"
    assert s3.put_object.call_args.kwargs["IfNoneMatch"] == "*"


def test_concurrent_publication_cannot_be_overwritten_by_an_older_run():
    s3 = Mock()
    s3.get_object.side_effect = [object_response("batch1", 10), object_response("replay", 30)]
    s3.put_object.side_effect = s3_error("PreconditionFailed", "PutObject")
    assert promote(s3, "web", {"run_id": "batch2", "completed_ms": 20}) == "superseded"
    assert s3.put_object.call_count == 1
    assert s3.put_object.call_args.kwargs["IfMatch"] == '"current"'


def test_publishing_same_completed_run_twice_is_idempotent():
    s3 = Mock()
    s3.get_object.return_value = object_response("batch1", 10)
    assert promote(s3, "web", {"run_id": "batch1", "completed_ms": 10}) == "already_current"
    s3.put_object.assert_not_called()


def test_replay_keeps_batch_one_baseline_in_immutable_snapshot(monkeypatch):
    baseline = [{"reconciliation_status": "UNPAID_PENDING", "records": "2"}]
    objects = {
        "bronze/replay/manifest.json": {"after_run": "batch2"},
        "control/dashboard/batch2/attempt-1.json": {"batch": 2, "baseline": baseline},
    }
    monkeypatch.setattr(publish, "get_json", lambda _client, _bucket, key, **_: objects.get(key))
    put = Mock()
    monkeypatch.setattr(publish, "put_immutable", put)
    monkeypatch.setattr(publish.boto3, "client", Mock())
    athena = Mock()
    athena.run.return_value = {"rows": []}
    monkeypatch.setattr(publish, "Athena", Mock(return_value=athena))
    monkeypatch.setenv("WORKGROUP", "analyst")
    monkeypatch.setenv("DATABASE", "chronosledger")
    store = Mock()
    store.get.return_value = {"attempt": 1}

    publish.capture(Mock(), "lake", store, {"run_id": "replay", "attempt": 2, "batch": 2, "counts": {}})

    _, bucket, key, content, media_type = put.call_args.args
    assert (bucket, key, media_type) == ("lake", "control/dashboard/replay/attempt-2.json", "application/json")
    assert json.loads(content)["baseline"] == baseline
    assert "WHERE run_id = 'replay'" in athena.run.call_args.args[0]
