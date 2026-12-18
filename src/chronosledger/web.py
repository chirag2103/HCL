import os

import boto3
from botocore.exceptions import ClientError


ROUTES = {"/": "index.html", "/index.html": "index.html", "/app.js": "app.js",
          "/styles.css": "styles.css", "/latest.json": "latest.json", "/verification.json": "verification.json"}


def handler(event, _context):
    method = event.get("requestContext", {}).get("http", {}).get("method")
    if method not in {"GET", "HEAD"}:
        return {"statusCode": 405, "headers": {"allow": "GET, HEAD"}, "body": ""}
    key = ROUTES.get(event.get("rawPath"))
    if not key:
        return {"statusCode": 404, "body": ""}
    try:
        content = boto3.client("s3").get_object(Bucket=os.environ["DASHBOARD_BUCKET"], Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in {"NoSuchKey", "AccessDenied", "403", "404"}:
            return {"statusCode": 404, "headers": {"cache-control": "no-store"}, "body": ""}
        raise
    with content["Body"] as body:
        return {
            "statusCode": 200,
            "headers": {
                "content-type": content["ContentType"],
                "cache-control": content.get("CacheControl", "public, max-age=30"),
                "content-security-policy": "default-src 'self'; base-uri 'none'; frame-ancestors 'none'",
                "x-content-type-options": "nosniff",
            },
            "body": body.read().decode("utf-8") if method == "GET" else "",
        }
