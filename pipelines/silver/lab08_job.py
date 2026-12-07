"""Run the manifest-scoped Silver transformation on AWS Glue."""

from importlib.resources import files
import json
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from pyspark import SparkContext
from pyspark.sql import DataFrame

from mobility_simulator.contracts import Contracts
from pipelines.bronze.bronze_data import MAX_BYTES, dump, sha256, validate_manifest
from pipelines.silver.contract import load_batch
from pipelines.silver.transform import publish

OPTIONS = (
    "JOB_NAME", "bucket", "account", "region", "manifest_key", "manifest_sha256", "run_id",
    "silver_prefix", "quarantine_prefix",
)


def main() -> None:
    try:
        args = getResolvedOptions(sys.argv, list(OPTIONS))
        s3 = boto3.session.Session(region_name=args["region"]).client(
            "s3", config=Config(connect_timeout=5, read_timeout=15, retries={
                "mode": "standard", "total_max_attempts": 3,
            }),
        )
        location = {"Bucket": args["bucket"], "ExpectedBucketOwner": args["account"]}

        def require_new_object(params: dict, **_kwargs: object) -> None:
            # Glue 5.0's bundled botocore predates the modeled PutObject parameter.
            params["headers"]["If-None-Match"] = "*"

        s3.meta.events.register("before-call.s3.PutObject", require_new_object)

        def read(key: str, limit: int) -> bytes:
            response = s3.get_object(**location, Key=key)
            with response["Body"] as body:
                if response["ContentLength"] > limit or response.get("ServerSideEncryption") != "AES256":
                    raise ValueError("Unexpected source object size or encryption")
                return body.read(limit + 1)

        def write(key: str, body: bytes, content_type: str) -> None:
            s3.put_object(
                **location, Key=key, Body=body, ContentType=content_type,
                ServerSideEncryption="AES256",
            )

        body = read(args["manifest_key"], MAX_BYTES)
        if sha256(body) != args["manifest_sha256"]:
            raise ValueError("Manifest SHA-256 mismatch")
        manifest = json.loads(body)
        validate_manifest(manifest)
        if manifest["bucket"] != location["Bucket"]:
            raise ValueError("Manifest bucket differs from the job configuration")
        records, registry = load_batch(
            manifest, args["run_id"], lambda item: read(item["key"], item["size_bytes"]),
            Contracts(files("silver_schemas")),
        )
        context = GlueContext(SparkContext.getOrCreate())
        job = Job(context)
        job.init(args["JOB_NAME"], args)

        def bridge(data: DataFrame) -> DataFrame:
            return DynamicFrame.fromDF(data, context, "silver").toDF()

        def quarantine(data: bytes) -> None:
            write(args["quarantine_prefix"] + "records.ndjson", data, "application/x-ndjson")

        result = publish(context.spark_session, records, registry,
                         f"s3://{location['Bucket']}/{args['silver_prefix']}", quarantine, bridge)
        result.update(batch_id=manifest["batch_id"], run_id=args["run_id"], manifest_sha256=args["manifest_sha256"])
        write(args["quarantine_prefix"] + "summary.json", dump(result), "application/json")
        job.commit()
        print(json.dumps({"event": "silver_reconciled", **result}, sort_keys=True), flush=True)
    except (BotoCoreError, ClientError, EOFError, OSError, ValueError, KeyError) as error:
        print(json.dumps({"event": "silver_failed", "error": str(error)}), file=sys.stderr, flush=True)
        raise


if __name__ == "__main__":
    main()
