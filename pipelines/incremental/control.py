"""AWS Lambda handlers for workflow control and independent Kinesis consumption."""

from base64 import b64decode
from hashlib import sha256
import json
import os
import re
from time import monotonic_ns, time_ns

from botocore.exceptions import ClientError

from pipelines.incremental.state import ATTEMPT, DIGEST, Json, plan_work, publication
from pipelines.incremental.storage import Storage


def location() -> tuple[Storage, str]:
    return Storage(os.environ["LAB_BUCKET"], os.environ["LAB_ACCOUNT"]), os.environ["LAB_PREFIX"]


def get_work(storage: Storage, prefix: str, attempt: str, digest: str) -> tuple[Json, str]:
    if not ATTEMPT.fullmatch(attempt):
        raise ValueError("Invalid attempt")
    raw, _ = storage.read(f"{prefix}attempts/{attempt}/work.json")
    work = json.loads(raw)
    if work["attempt"] != attempt or work["digest"] != digest:
        raise ValueError("Attempt does not match requested manifest")
    return work, sha256(raw).hexdigest()


def observation(
    run_id: str, event: Json, outcome: str, elapsed_ms: int, quarantined: int | None = None,
) -> Json:
    record = {"schema_version": "1.0.0", "event": "incremental_control", "RunId": run_id,
              "request_id": event.get("request", {}).get("request_id"), "attempt": event.get("attempt"),
              "operation": event.get("operation"), "outcome": outcome}
    if quarantined is not None:
        record.update({
            "PromotionTime": elapsed_ms, "QuarantinedRecords": quarantined,
            "_aws": {"Timestamp": time_ns() // 1_000_000, "CloudWatchMetrics": [{
                "Namespace": "MobilityDataSpace/Lab12", "Dimensions": [["RunId"]],
                "Metrics": [{"Name": "PromotionTime", "Unit": "Milliseconds"},
                            {"Name": "QuarantinedRecords", "Unit": "Count"}],
            }]},
        })
    return record


def handle(event: Json, _context: object) -> Json:
    run_id = os.getenv("LAB_OBSERVABILITY")
    start = monotonic_ns()
    try:
        result, quarantined = process(event)
    except Exception:
        if run_id:
            print(json.dumps(observation(run_id, event, "failed", 0)), flush=True)
        raise
    if run_id:
        elapsed_ms = (monotonic_ns() - start) // 1_000_000
        print(json.dumps(observation(run_id, event, result["action"], elapsed_ms, quarantined)), flush=True)
    return result


def process(event: Json) -> tuple[Json, int | None]:
    storage, prefix = location()
    key = prefix + "checkpoint.json"
    request = event["request"]
    digest = request["manifest_sha256"]
    if not DIGEST.fullmatch(digest):
        raise ValueError("Invalid manifest digest")
    checkpoint, etag = storage.json(key)
    if digest in checkpoint["processed"]:
        return {"action": "skip", "digest": digest}, None
    if event["operation"] == "prepare":
        resume = request.get("resume_attempt")
        if resume is not None:
            get_work(storage, prefix, resume, digest)
            return {"action": "promote", "attempt": resume}, None
        manifest, _ = storage.read(f"{prefix}manifests/{digest}.json")
        if sha256(manifest).hexdigest() != digest:
            raise ValueError("Manifest hash mismatch")
        attempt = event["attempt"]
        work = plan_work(checkpoint, etag, json.loads(manifest), digest, attempt, prefix)
        if work is None:
            return {"action": "skip", "digest": digest}, None
        target = f"{prefix}attempts/{attempt}/work.json"
        try:
            storage.write_json(target, work)
        except ClientError as error:
            if error.response["Error"]["Code"] != "PreconditionFailed":
                raise
            prior, _ = get_work(storage, prefix, attempt, digest)
            if prior != work:
                raise ValueError("Existing attempt was prepared from another checkpoint") from error
        print(json.dumps({"event": "incremental_prepared", "attempt": attempt, "dates": sorted(work["days"])}))
        return {"action": "compute", "attempt": attempt}, None
    if event["operation"] != "promote":
        raise ValueError("Unsupported workflow operation")
    attempt = event["attempt"]
    work, checksum = get_work(storage, prefix, attempt, digest)
    if work["etag"] != etag:
        raise ValueError("The checkpoint changed after this attempt was prepared")
    report, _ = storage.json(f"{prefix}attempts/{attempt}/report.json")
    if report["work_sha256"] != checksum:
        raise ValueError("Staged report references different work")
    candidate = publication(prefix, checkpoint, work, report)
    for day in work["days"]:
        for output in candidate["days"][day]["outputs"].values():
            storage.check_output(output)
    if request.get("simulate_failure") is True:
        raise ValueError("Simulated failure before checkpoint promotion")
    quarantined = sum(candidate["days"][day]["quarantine"] for day in work["days"])
    try:
        storage.write_json(key, candidate, etag)
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"PreconditionFailed", "ConditionalRequestConflict"}:
            raise
        latest, _ = storage.json(key)
        if digest in latest["processed"]:
            return {"action": "skip", "digest": digest}, None
        raise ValueError("Another execution promoted a different checkpoint") from error
    print(json.dumps({"event": "incremental_promoted", "attempt": attempt, "dates": sorted(work["days"])}))
    return {"action": "published", "attempt": attempt, "digest": digest}, quarantined


def consume(event: Json, _context: object) -> Json:
    storage, prefix = location()
    for record in event["Records"]:
        delivery = record["kinesis"]
        sequence = delivery["sequenceNumber"]
        event_id = record["eventID"]
        if not sequence.isdecimal() or not re.fullmatch(r"shardId-\d+:\d+", event_id):
            raise ValueError("Invalid Kinesis sequence identity")
        body = b64decode(delivery["data"], validate=True)
        sample = {"sha256": sha256(body).hexdigest(), "sequence": sequence, "event_id": event_id,
                  "arrived_at": delivery["approximateArrivalTimestamp"]}
        key = f"{prefix}consumer/{event_id.replace(':', '-')}.json"
        try:
            storage.write_json(key, sample)
        except ClientError as error:
            if error.response["Error"]["Code"] != "PreconditionFailed" or storage.json(key)[0] != sample:
                raise
    print(json.dumps({"event": "kinesis_consumed", "records": len(event["Records"])}))
    return {"observed": len(event["Records"])}
