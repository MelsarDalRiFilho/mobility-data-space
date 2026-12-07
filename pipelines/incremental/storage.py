"""Small protected S3 reads and conditional writes for the Lab 10 workflow."""

from hashlib import sha256
import json
from typing import Any

import boto3
from botocore.config import Config

from pipelines.incremental.state import MAX_BYTES, Json, encode


class Storage:
    def __init__(self, bucket: str, owner: str) -> None:
        self.s3 = boto3.client("s3", config=Config(connect_timeout=4, read_timeout=12, retries={
            "mode": "standard", "total_max_attempts": 3,
        }))
        self.location = {"Bucket": bucket, "ExpectedBucketOwner": owner}

    def read(self, key: str, limit: int = MAX_BYTES) -> tuple[bytes, str]:
        response = self.s3.get_object(**self.location, Key=key)
        with response["Body"] as stream:
            if response["ContentLength"] > limit or response.get("ServerSideEncryption") != "AES256":
                raise ValueError("Unexpected S3 object size or encryption")
            return stream.read(limit + 1), response["ETag"]

    def json(self, key: str) -> tuple[Json, str]:
        content, etag = self.read(key)
        return json.loads(content), etag

    def verified(self, entry: Json) -> bytes:
        raw, _ = self.read(entry["key"], entry["size_bytes"])
        if len(raw) != entry["size_bytes"] or sha256(raw).hexdigest() != entry["sha256"]:
            raise ValueError("Immutable input bytes differ from the manifest")
        return raw

    def write(self, key: str, body: bytes, etag: str | None = None, kind: str = "application/json") -> None:
        name = "before-call.s3.PutObject"

        def condition(params: dict[str, Any], **_kwargs: object) -> None:
            # Glue 5.0's bundled service model predates the conditional PutObject parameters.
            header = "If-Match" if etag is not None else "If-None-Match"
            params["headers"][header] = etag if etag is not None else "*"

        self.s3.meta.events.register(name, condition)
        try:
            self.s3.put_object(**self.location, Key=key, Body=body, ContentType=kind, ServerSideEncryption="AES256")
        finally:
            self.s3.meta.events.unregister(name, condition)

    def write_json(self, key: str, document: Json, etag: str | None = None) -> None:
        self.write(key, encode(document), etag)

    def check_output(self, key: str) -> None:
        response = self.s3.head_object(**self.location, Key=key)
        if response.get("ServerSideEncryption") != "AES256" or not response["ContentLength"]:
            raise ValueError("Missing or unexpectedly encrypted staged product")

    def parquet(self, prefix: str) -> list[str]:
        pages = self.s3.get_paginator("list_objects_v2")
        return sorted(item["Key"] for page in pages.paginate(**self.location, Prefix=prefix)
                      for item in page.get("Contents", []) if item["Key"].endswith(".parquet"))
