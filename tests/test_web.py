import io
from unittest.mock import Mock

from chronosledger import web


def request(path, method="GET"):
    return {"rawPath": path, "requestContext": {"http": {"method": method}}}


def test_dashboard_route_allowlist_rejects_private_paths_and_writes(monkeypatch):
    client = Mock()
    monkeypatch.setattr(web.boto3, "client", client)
    assert web.handler(request("/bronze/manifest.json"), None)["statusCode"] == 404
    assert web.handler(request("/latest.json", "PUT"), None)["statusCode"] == 405
    client.assert_not_called()


def test_dashboard_serves_aggregate_snapshot_from_web_bucket(monkeypatch):
    s3 = Mock()
    s3.get_object.return_value = {"Body": io.BytesIO(b'{"schema_version":1}'), "ContentType": "application/json"}
    monkeypatch.setenv("DASHBOARD_BUCKET", "dashboard")
    monkeypatch.setattr(web.boto3, "client", Mock(return_value=s3))
    response = web.handler(request("/latest.json"), None)
    s3.get_object.assert_called_once_with(Bucket="dashboard", Key="latest.json")
    assert response["statusCode"] == 200
    assert response["headers"]["content-type"] == "application/json"
    assert response["body"] == '{"schema_version":1}'
