"""AWS Lambda handlers for workflow control and independent Kinesis consumption."""

from base64 import b64decode
from hashlib import sha256
import json
import os
import re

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


def handle(event: Json, _context: object) -> Json:
    storage, prefix = location()
    key = prefix + "checkpoint.json"
    request = event["request"]
    digest = request["manifest_sha256"]
    if not DIGEST.fullmatch(digest):
        raise ValueError("Invalid manifest digest")
    checkpoint, etag = storage.json(key)
    if digest in checkpoint["processed"]:
        return {"action": "skip", "digest": digest}
    if event["operation"] == "prepare":
        resume = request.get("resume_attempt")
        if resume is not None:
            get_work(storage, prefix, resume, digest)
            return {"action": "promote", "attempt": resume}
        manifest, _ = storage.read(f"{prefix}manifests/{digest}.json")
        if sha256(manifest).hexdigest() != digest:
            raise ValueError("Manifest hash mismatch")
        attempt = event["attempt"]
        work = plan_work(checkpoint, etag, json.loads(manifest), digest, attempt, prefix)
        if work is None:
            return {"action": "skip", "digest": digest}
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
        return {"action": "compute", "attempt": attempt}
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
    try:
        storage.write_json(key, candidate, etag)
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"PreconditionFailed", "ConditionalRequestConflict"}:
            raise
        latest, _ = storage.json(key)
        if digest in latest["processed"]:
            return {"action": "skip", "digest": digest}
        raise ValueError("Another execution promoted a different checkpoint") from error
    print(json.dumps({"event": "incremental_promoted", "attempt": attempt, "dates": sorted(work["days"])}))
    return {"action": "published", "attempt": attempt, "digest": digest}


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
