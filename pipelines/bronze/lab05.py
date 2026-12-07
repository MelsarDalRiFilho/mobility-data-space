"""Run the Lab 05 Bronze workflow with the AWS CLI."""

from argparse import ArgumentParser
from base64 import b64encode
from collections import Counter
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile
from zlib import error as ZlibError

from pipelines.bronze.bronze_data import (
    MAX_BYTES, Json, describe, dump, inspect_batch, inspect_telemetry, prepare,
    read_json, validate_manifest, verify_bytes,
)

PROFILE = "mobility-lab"
REGION = "us-east-2"
RULE: Json = {
    "ID": "mobility-lab05-disposable-30-days",
    "Filter": {"Prefix": "lab-tests/05/"},
    "Status": "Disabled",
    "Expiration": {"Days": 30},
}


class AwsError(RuntimeError):
    """An AWS CLI request failed."""

    def has_code(self, code: str) -> bool:
        return f"({code}) when calling" in str(self)


def aws(
    service: str, operation: str, *args: str, write: bool = False,
    credentials: dict[str, str] | None = None,
) -> Json:
    profile = ("--profile", PROFILE) if credentials is None else ()
    command = [
        "aws", *profile, "--region", REGION, "--output", "json",
        "--no-cli-pager", "--no-cli-auto-prompt", "--cli-connect-timeout", "5",
        "--cli-read-timeout", "15", service, operation, *args,
    ]
    environment = {
        **os.environ,
        "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
        "AWS_CLI_ERROR_FORMAT": "legacy",
        "AWS_RETRY_MODE": "standard",
        "AWS_MAX_ATTEMPTS": "1" if write else "3",
    }
    if credentials is not None:
        environment.pop("AWS_PROFILE", None)
        environment.pop("AWS_DEFAULT_PROFILE", None)
        environment.update({
            "AWS_ACCESS_KEY_ID": credentials["AccessKeyId"],
            "AWS_SECRET_ACCESS_KEY": credentials["SecretAccessKey"],
            "AWS_SESSION_TOKEN": credentials["SessionToken"],
        })
    result = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=60)
    if result.returncode:
        raise AwsError(f"{operation}: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


class Bucket:
    def __init__(self, name: str, expected_account: str) -> None:
        self.args = ("--bucket", name, "--expected-bucket-owner", expected_account)

    def call(self, operation: str, *args: str, write: bool = False) -> Json:
        return aws("s3api", operation, *self.args, *args, write=write)

    def check_controls(self) -> None:
        location = self.call("get-bucket-location")
        public = self.call("get-public-access-block")["PublicAccessBlockConfiguration"]
        encryption = self.call("get-bucket-encryption")["ServerSideEncryptionConfiguration"]["Rules"]
        ownership = self.call("get-bucket-ownership-controls")["OwnershipControls"]["Rules"]
        if (
            location["LocationConstraint"] != REGION
            or not all(public[setting] for setting in (
                "BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets",
            ))
            or {rule["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] for rule in encryption} != {"AES256"}
            or ownership != [{"ObjectOwnership": "BucketOwnerEnforced"}]
        ):
            raise ValueError("Bucket location or protection differs from Lab 01")

    def read(self, entry: Json, destination: Path) -> bytes:
        key = ("--key", entry["key"])
        head = self.call("head-object", *key)
        if head["ContentLength"] != entry["size_bytes"] or head.get("ServerSideEncryption") != "AES256":
            raise ValueError(f"Unexpected object size or encryption for {entry['dataset']}")
        metadata = self.call(
            "get-object", *key, "--if-match", head["ETag"], "--checksum-mode", "ENABLED",
            str(destination),
        )
        if metadata.get("ServerSideEncryption") != "AES256":
            raise ValueError("Downloaded object is missing SSE-S3")
        body = destination.read_bytes()
        verify_bytes(entry, body)
        return body

    def upload(self, entry: Json, source: Path, destination: Path) -> None:
        verify_bytes(entry, source.read_bytes())
        checksum = b64encode(bytes.fromhex(entry["sha256"])).decode("ascii")
        try:
            self.call(
                "put-object", "--key", entry["key"], "--body", str(source),
                "--if-none-match", "*", "--server-side-encryption", "AES256",
                "--checksum-sha256", checksum, write=True,
            )
        except AwsError as error:
            if not error.has_code("PreconditionFailed"):
                raise
        self.read(entry, destination)

    def lifecycle(self) -> Json:
        try:
            return self.call("get-bucket-lifecycle-configuration")
        except AwsError as error:
            if not error.has_code("NoSuchLifecycleConfiguration"):
                raise
            return {}


def validated_bucket(manifest: Json, plan: Json) -> Bucket:
    expected = plan["account"]
    if (
        not re.fullmatch(r"[0-9]{12}", expected) or plan["bucket"] != manifest["bucket"]
        or plan["region"] != REGION
    ):
        raise ValueError("Batch destination differs from the Lab 04 inventory")
    configured = subprocess.check_output(
        ["aws", "configure", "get", "region", "--profile", PROFILE], text=True, timeout=5,
    ).strip()
    if configured != REGION:
        raise ValueError(f"Configure the {PROFILE} profile for {REGION}")
    identity = aws("sts", "get-caller-identity")
    if identity["Account"] != expected or not identity["Arn"].startswith(f"arn:aws:sts::{expected}:assumed-role/"):
        raise ValueError("STS must return a temporary assumed role in the expected account")
    bucket = Bucket(manifest["bucket"], expected)
    bucket.check_controls()
    return bucket


def manifest_entry(manifest: Json, source: Path) -> Json:
    key = f"reference/bronze-manifests/{manifest['batch_id']}.json"
    return describe("manifest", key, source.name, source.read_bytes())


def publish(bucket: Bucket, manifest: Json, state: Path) -> Json:
    with TemporaryDirectory() as temporary:
        download = Path(temporary) / "object"
        for entry in manifest["objects"]:
            if entry["dataset"] != "telemetry":
                verify_bytes(entry, (state / entry["source"]).read_bytes())
        for entry in manifest["objects"]:
            if entry["dataset"] == "telemetry":
                bucket.read(entry, download)
            else:
                bucket.upload(entry, state / entry["source"], download)
        source = state / "manifest.json"
        bucket.upload(manifest_entry(manifest, source), source, download)
    return {"objects_verified": len(manifest["objects"]), "manifest_published": True}


def replay(bucket: Bucket, manifest: Json, state: Path) -> Json:
    samples: dict[str, bytes] = {}
    counts: Counter[str] = Counter()
    with TemporaryDirectory() as temporary:
        download = Path(temporary) / "object"
        bucket.read(manifest_entry(manifest, state / "manifest.json"), download)
        for entry in manifest["objects"]:
            body = bucket.read(entry, download)
            if entry["dataset"] == "telemetry":
                inspect_telemetry(body, counts)
            else:
                samples[entry["dataset"]] = body
    return {
        **inspect_batch(samples),
        "objects_verified": len(manifest["objects"]),
        "telemetry_records": counts.total(),
        "unique_event_ids": len(counts),
        "duplicates": counts.total() - len(counts),
    }


def lifecycle(bucket: Bucket, state: Path) -> Json:
    before = bucket.lifecycle()
    snapshot = state / "lifecycle-before.json"
    if not snapshot.exists():
        with snapshot.open("xb") as output:
            output.write(dump(before))
    previous = before.get("Rules", [])
    matching = [rule for rule in previous if rule.get("ID") == RULE["ID"]]
    if matching and matching != [RULE]:
        raise ValueError("Lifecycle rule ID already exists with a different definition")
    if not matching:
        proposed = state / "lifecycle-proposed.json"
        proposed.write_bytes(dump({"Rules": [*previous, RULE]}))
        option = ()
        if default_size := before.get("TransitionDefaultMinimumObjectSize"):
            option = ("--transition-default-minimum-object-size", default_size)
        if bucket.lifecycle() != before:
            raise ValueError("Lifecycle changed during inspection. Review before applying.")
        bucket.call(
            "put-bucket-lifecycle-configuration", "--lifecycle-configuration",
            f"file://{proposed.resolve()}", *option, write=True,
        )
    after = bucket.lifecycle()
    wanted = previous if matching else [*previous, RULE]
    actual = after.get("Rules", [])
    if sorted(map(dump, actual)) != sorted(map(dump, wanted)):
        raise ValueError("Lifecycle read-back differs from the proposed configuration")
    if before.get("TransitionDefaultMinimumObjectSize") not in (
        None, after.get("TransitionDefaultMinimumObjectSize"),
    ):
        raise ValueError("Lifecycle default transition size changed")
    (state / "lifecycle-after.json").write_bytes(dump(after))
    return {"rule_status": RULE["Status"], "previous_rules": len(previous), "result_rules": len(actual)}


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--lab04-plan", required=True, type=Path)
    parser.add_argument("--state", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    local = actions.add_parser("prepare")
    local.add_argument("--batch", required=True)
    local.add_argument("--lab04-evidence", required=True, type=Path)
    local.add_argument("--inputs", type=Path)
    actions.add_parser("publish").add_argument("--execute", action="store_true", required=True)
    actions.add_parser("replay")
    actions.add_parser("lifecycle").add_argument("--execute", action="store_true", required=True)
    args = parser.parse_args()
    plan: Json = {}
    try:
        plan = read_json(args.lab04_plan)
        if args.action == "prepare":
            result = prepare(plan, args.lab04_evidence, args.state, args.batch, args.inputs)
        else:
            source = args.state / "manifest.json"
            if source.stat().st_size > MAX_BYTES:
                raise ValueError("Manifest exceeds size limit")
            manifest = read_json(source)
            validate_manifest(manifest)
            bucket = validated_bucket(manifest, plan)
            if args.action == "lifecycle":
                result = lifecycle(bucket, args.state)
            else:
                operation = {"publish": publish, "replay": replay}[args.action]
                result = operation(bucket, manifest, args.state)
        print(json.dumps({"action": args.action, **result}, sort_keys=True))
        return 0
    except (
        AwsError, ValueError, KeyError, TypeError, AttributeError, OSError, EOFError,
        csv.Error, BadZipFile, ZlibError, subprocess.SubprocessError,
    ) as error:
        message = str(error)
        if account := plan.get("account"):
            message = message.replace(account, "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
