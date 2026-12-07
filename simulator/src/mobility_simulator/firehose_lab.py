"""Plan, provision and verify the Lab 04 IoT-to-S3 pipeline with the AWS CLI."""

from argparse import ArgumentParser
from collections import Counter
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep
from typing import Any
from uuid import uuid4
from zlib import error as GzipError

from .__main__ import log
from .firehose_plan import BRONZE, BUFFER_SECONDS, LOG_STREAM, build_plan
from .firehose_verify import MAX_OBJECT_BYTES, count_records, make_manifest, publish, read_json, utc_now, write_json
from .iot_mqtt import MQTTError
from .iot_plan import REGION

ROOT = Path(__file__).resolve().parents[3]
PROFILE = "mobility-lab"
POLICY_NAME = "mobility-lab04"
TAGS = {"project": "mobility-data-space", "environment": "lab", "managed-by": "aws-cli", "lab": "04"}
_WAIT_SECONDS = 240
_MAX_OBJECTS = 16


class AwsError(RuntimeError):
    """An AWS CLI call did not complete successfully."""


def aws(service: str, operation: str, *args: str, change: bool = False) -> dict[str, Any]:
    environment = {
        **os.environ,
        "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
        "AWS_CLI_ERROR_FORMAT": "legacy",
        "AWS_RETRY_MODE": "standard",
        "AWS_MAX_ATTEMPTS": "1" if change else "3",
    }
    command = [
        "aws", "--profile", PROFILE, "--region", REGION, "--no-cli-pager", "--no-cli-auto-prompt",
        "--cli-connect-timeout", "5", "--cli-read-timeout", "15", "--output", "json",
        service, operation, *args,
    ]
    result = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=55)
    if result.returncode:
        raise AwsError(f"{service} {operation}: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


def ensure_absent(service: str, operation: str, *args: str, code: str) -> None:
    try:
        aws(service, operation, *args)
    except AwsError as error:
        if f"({code}) when calling" not in str(error):
            raise
        return
    raise ValueError(f"Resource already exists for {service} {operation}. Review the private inventory.")


def validate_identity(plan: dict[str, Any]) -> None:
    if os.getenv("AWS_PROFILE") != PROFILE or os.getenv("AWS_REGION") != REGION:
        raise ValueError(f"Set AWS_PROFILE={PROFILE} and AWS_REGION={REGION}.")
    configured = subprocess.check_output(
        ["aws", "configure", "get", "region", "--profile", PROFILE], text=True, timeout=5,
    ).strip()
    if configured != REGION:
        raise ValueError(f"The AWS profile must be configured for {REGION}.")
    identity = aws("sts", "get-caller-identity")
    if (
        identity["Account"] != plan["account"]
        or identity["Arn"].endswith(":root")
        or not identity["Arn"].startswith(f"arn:aws:sts::{plan['account']}:assumed-role/")
    ):
        raise ValueError("STS did not return a temporary assumed role in the expected Lab 03 account.")
    log("firehose_identity_verified", profile=PROFILE, region=REGION, account_suffix=plan["account"][-4:])


def validate_source(plan: dict[str, Any], source: dict[str, Any], directory: Path) -> None:
    bucket = ("--bucket", plan["bucket"], "--expected-bucket-owner", plan["account"])
    location = aws("s3api", "get-bucket-location", *bucket)
    public = aws("s3api", "get-public-access-block", *bucket)["PublicAccessBlockConfiguration"]
    ownership = aws("s3api", "get-bucket-ownership-controls", *bucket)["OwnershipControls"]["Rules"]
    encryption = aws("s3api", "get-bucket-encryption", *bucket)["ServerSideEncryptionConfiguration"]["Rules"]
    if (
        location["LocationConstraint"] != REGION
        or set(public) != {"BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"}
        or not all(public.values())
        or ownership != [{"ObjectOwnership": "BucketOwnerEnforced"}]
        or [rule["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] for rule in encryption] != ["AES256"]
    ):
        raise ValueError("Lab 01 bucket location or protection differs from its verified configuration.")
    endpoint = aws("iot", "describe-endpoint", "--endpoint-type", "iot:Data-ATS")["endpointAddress"]
    if endpoint != (directory / "endpoint.txt").read_text(encoding="utf-8").strip():
        raise ValueError("The saved Lab 03 MQTT endpoint does not match the verified account.")
    for vehicle in source["vehicles"]:
        client_id = vehicle["client_id"]
        credentials = directory / client_id
        cert = read_json(credentials / "certificate-created.json")
        cert_id = cert["certificateId"]
        cert_arn = f"arn:aws:iot:{REGION}:{plan['account']}:cert/{cert_id}"
        status = aws("iot", "describe-certificate", "--certificate-id", cert_id)["certificateDescription"]
        principals = aws("iot", "list-thing-principals-v2", "--thing-name", client_id)["thingPrincipalObjects"]
        attached = aws("iot", "list-attached-policies", "--target", cert_arn)["policies"]
        if (
            status["status"] != "ACTIVE" or status["certificateArn"] != cert_arn
            or principals != [{"principal": cert_arn, "thingPrincipalType": "EXCLUSIVE_THING"}]
            or [entry["policyName"] for entry in attached] != [vehicle["policy_name"]]
            or not (credentials / "private.key").is_file()
            or (credentials / "certificate.pem").read_text(encoding="utf-8").strip() != status["certificatePem"].strip()
        ):
            raise ValueError(f"Lab 03 AWS identity differs from the saved inventory for {client_id}.")
    log("firehose_source_verified", vehicles=len(source["vehicles"]))


def save_change(state: Path, name: str, service: str, operation: str, *args: str) -> None:
    log("firehose_provision_step", service=service, operation=operation, evidence=name)
    write_json(state / f"{name}.json", aws(service, operation, *args, change=True))


def describe_stream(plan: dict[str, Any]) -> dict[str, Any]:
    return aws("firehose", "describe-delivery-stream", "--delivery-stream-name", plan["stream"])[
        "DeliveryStreamDescription"
    ]


def check_stream(stream: dict[str, Any], plan: dict[str, Any]) -> None:
    if (
        stream["DeliveryStreamARN"] != plan["stream_arn"]
        or stream["DeliveryStreamType"] != "DirectPut"
        or stream["DeliveryStreamStatus"] != "ACTIVE"
        or len(stream["Destinations"]) != 1
    ):
        raise ValueError("Firehose stream identity, type or readiness differs from the approved plan.")
    actual = stream["Destinations"][0]["ExtendedS3DestinationDescription"]
    if any(actual.get(name) != value for name, value in plan["destination"].items()):
        raise ValueError("Firehose S3 destination differs from the approved plan.")


def get_rule(plan: dict[str, Any], *, disabled: bool) -> dict[str, Any]:
    result = aws("iot", "get-topic-rule", "--rule-name", plan["rule"])
    expected = {**plan["topic_rule"], "ruleDisabled": disabled}
    actual = result["rule"]
    if result["ruleArn"] != plan["rule_arn"] or any(actual.get(key) != value for key, value in expected.items()):
        raise ValueError("IoT rule configuration differs from the approved plan.")
    return result


def provision(plan: dict[str, Any], state: Path) -> None:
    for role in plan["roles"]:
        ensure_absent("iam", "get-role", "--role-name", role, code="NoSuchEntity")
    rules = aws("iot", "list-topic-rules").get("rules", [])
    if any(rule["ruleName"] == plan["rule"] for rule in rules):
        raise ValueError("IoT rule already exists. Review the private inventory.")
    ensure_absent("firehose", "describe-delivery-stream", "--delivery-stream-name", plan["stream"],
                  code="ResourceNotFoundException")
    groups = aws("logs", "describe-log-groups", "--log-group-name-prefix", plan["log_group"])["logGroups"]
    if any(group["logGroupName"] == plan["log_group"] for group in groups):
        raise ValueError("CloudWatch log group already exists. Review the private inventory.")

    state.mkdir(parents=True, exist_ok=False)
    write_json(state / "plan.json", plan)
    tags = [f"Key={key},Value={value}" for key, value in TAGS.items()]
    log_group = ("--log-group-name", plan["log_group"])
    for role, configuration in plan["roles"].items():
        args = ("--role-name", role)
        save_change(state, role, "iam", "create-role", *args,
                    "--assume-role-policy-document", json.dumps(configuration["trust"]), "--tags", *tags)
        save_change(state, f"{role}-policy", "iam", "put-role-policy", *args,
                    "--policy-name", POLICY_NAME, "--policy-document", json.dumps(configuration["policy"]))
    save_change(state, "log-group", "logs", "create-log-group", *log_group, "--tags", json.dumps(TAGS))
    save_change(state, "retention", "logs", "put-retention-policy", *log_group, "--retention-in-days", "7")
    save_change(state, "log-stream", "logs", "create-log-stream", *log_group, "--log-stream-name", LOG_STREAM)
    sleep(15)
    save_change(state, "stream-created", "firehose", "create-delivery-stream",
                "--delivery-stream-name", plan["stream"], "--delivery-stream-type", "DirectPut",
                "--extended-s3-destination-configuration", json.dumps(plan["destination"]), "--tags", *tags)
    stream = describe_stream(plan)
    for _ in range(14):
        if stream["DeliveryStreamStatus"] != "CREATING":
            break
        sleep(5)
        stream = describe_stream(plan)
    write_json(state / "stream.json", stream)
    check_stream(stream, plan)
    save_change(state, "rule-created", "iot", "create-topic-rule", "--rule-name", plan["rule"],
                "--topic-rule-payload", json.dumps(plan["topic_rule"]), "--tags", "&".join(f"{key}={value}" for key, value in TAGS.items()))
    write_json(state / "rule.json", get_rule(plan, disabled=True))
    (state / "provisioned").touch(exist_ok=False)
    log("firehose_provisioned", stream=plan["stream"])


def eligible_objects(plan: dict[str, Any]) -> dict[str, Any]:
    result = aws("s3api", "list-objects-v2", "--bucket", plan["bucket"],
                 "--expected-bucket-owner", plan["account"], "--prefix", BRONZE)
    prefix = re.escape(BRONZE) + r"arrival_date=\d{4}-\d{2}-\d{2}/hour=\d{2}/"
    pattern = re.compile(prefix + re.escape(plan["stream"]) + r"-\d+-[^/]+\.gz")
    return {obj["Key"]: obj for obj in result.get("Contents", []) if pattern.fullmatch(obj["Key"])}


def capture_observability(plan: dict[str, Any], evidence: Path, started: datetime) -> None:
    start_time = started.isoformat()
    end_time = utc_now().isoformat()
    errors = []
    for metric in ("IncomingRecords", "DeliveryToS3.Success"):
        try:
            result = aws("cloudwatch", "get-metric-statistics", "--namespace", "AWS/Firehose",
                         "--metric-name", metric, "--dimensions", f"Name=DeliveryStreamName,Value={plan['stream']}",
                         "--start-time", start_time, "--end-time", end_time,
                         "--period", "60", "--statistics", "Sum")
            write_json(evidence / f"{metric}.json", result)
            log("firehose_metric_observed", metric=metric, datapoints=len(result.get("Datapoints", [])))
        except (AwsError, subprocess.TimeoutExpired) as error:
            errors.append(str(error))
    try:
        write_json(evidence / "delivery-logs.json", aws(
            "logs", "get-log-events", "--log-group-name", plan["log_group"], "--log-stream-name", LOG_STREAM,
            "--start-time", str(int(started.timestamp() * 1000)), "--limit", "50", "--no-paginate",
        ))
    except (AwsError, subprocess.TimeoutExpired) as error:
        errors.append(str(error))
    if errors:
        write_json(evidence / "observability-errors.json", errors)
        raise ValueError("CloudWatch observations incomplete. See the private evidence.")


def reconcile(
    plan: dict[str, Any], evidence: Path, baseline: set[str], manifest: dict[str, Any], sent: dict[str, datetime]
) -> None:
    expected = Counter(entry["payload"]["event_id"] for entry in manifest["expected"])
    counts: Counter[str] = Counter()
    objects: dict[str, Any] = {}
    deadline = monotonic() + _WAIT_SECONDS
    settle = monotonic() + BUFFER_SECONDS + 30
    while monotonic() < deadline:
        candidates = {key: obj for key, obj in eligible_objects(plan).items() if key not in baseline}
        if len(candidates) > _MAX_OBJECTS:
            raise ValueError("Too many new objects for the bounded Lab 04 scenario.")
        for key, obj in candidates.items():
            if key in objects:
                continue
            if obj["Size"] > MAX_OBJECT_BYTES:
                raise ValueError("The S3 object exceeds the bounded Lab 04 download.")
            file = evidence / f"bronze-{len(objects) + 1}.ndjson.gz"
            metadata = aws("s3api", "get-object", "--bucket", plan["bucket"],
                           "--expected-bucket-owner", plan["account"], "--key", key, "--if-match", obj["ETag"],
                           str(file))
            if metadata["ServerSideEncryption"] != "AES256":
                raise ValueError("Expected SSE-S3 on the delivered object.")
            delivered = count_records(file, manifest)
            counts.update(delivered)
            modified = datetime.fromisoformat(obj["LastModified"].replace("Z", "+00:00"))
            objects[key] = {
                "key": key, "bytes": obj["Size"], "file": file.name, "counts": dict(delivered),
                "last_modified": obj["LastModified"],
                "latency_seconds": {event_id: round((modified - sent[event_id]).total_seconds(), 3)
                                    for event_id in delivered},
            }
        if monotonic() >= settle and counts >= expected:
            break
        sleep(10)
    write_json(evidence / "reconciliation.json", {
        "objects": list(objects.values()), "expected": dict(expected), "received": dict(counts),
        "missing": dict(expected - counts), "additional": dict(counts - expected),
        "excluded": manifest["excluded"]["payload"]["event_id"],
    })
    if not counts >= expected:
        raise ValueError("The S3 delivery window ended before all MQTT publications were reconciled.")
    log("firehose_bronze_reconciled", unique_events=len(counts), expected=sum(expected.values()),
        received=sum(counts.values()), additional=sum((counts - expected).values()), objects=len(objects))


def verify(plan: dict[str, Any], source: dict[str, Any], directory: Path, state: Path, ca: Path) -> None:
    if not (state / "provisioned").is_file() or read_json(state / "plan.json") != plan:
        raise ValueError("A completed provisioning result matching the planned resources is required.")
    if not ca.is_file():
        raise ValueError("A readable AWS IoT ATS root CA file is required.")
    check_stream(describe_stream(plan), plan)
    get_rule(plan, disabled=True)
    evidence = state / f"verify-{uuid4().hex}"
    evidence.mkdir()
    log("firehose_verification_started", evidence=evidence.name)
    baseline = set(eligible_objects(plan))
    manifest = make_manifest(source)
    write_json(evidence / "origin.json", manifest)
    started = utc_now()
    try:
        aws("iot", "enable-topic-rule", "--rule-name", plan["rule"], change=True)
        get_rule(plan, disabled=False)
        sleep(5)
        sent = publish(source, directory, ca, manifest, evidence)
        reconcile(plan, evidence, baseline, manifest, sent)
    finally:
        try:
            aws("iot", "disable-topic-rule", "--rule-name", plan["rule"], change=True)
            write_json(evidence / "disabled-rule.json", get_rule(plan, disabled=True))
        except (AwsError, ValueError, subprocess.TimeoutExpired):
            log("firehose_rule_disable_unconfirmed", rule=plan["rule"])
            raise
    capture_observability(plan, evidence, started)
    log("firehose_verification_completed", evidence=evidence.name)


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "provision", "verify"))
    parser.add_argument("--source", type=Path, required=True, help="Private Lab 03 inventory directory.")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--ca", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if args.command != "plan" and not args.execute:
        parser.error("AWS operations require --execute after explicit authorization.")
    if args.command == "verify" and args.ca is None:
        parser.error("Verification requires --ca.")
    os.umask(0o077)
    try:
        source = read_json(args.source / "plan.json")
        plan = build_plan(source, args.bucket, args.run_id)
        if args.command == "plan":
            print(json.dumps(plan, indent=2))
            return 0
        if not (args.source / "provisioned").is_file():
            raise ValueError("Expected a completed Lab 03 inventory.")
        state = ROOT / ".certificates" / "lab04" / args.run_id
        state.parent.mkdir(parents=True, exist_ok=True)
        with (state.parent / f"{args.run_id}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            validate_identity(plan)
            validate_source(plan, source, args.source)
            if args.command == "provision":
                provision(plan, state)
            else:
                with (args.source / "verify.lock").open("a") as source_lock:
                    fcntl.flock(source_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    verify(plan, source, args.source, state, args.ca)
    except (OSError, EOFError, GzipError, KeyError, TypeError, ValueError, AwsError, MQTTError,
            subprocess.SubprocessError) as error:
        log("firehose_lab_failed", error=str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
