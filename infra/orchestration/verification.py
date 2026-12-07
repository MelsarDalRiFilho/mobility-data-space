"""Exercise duplicate delivery, late-data recovery and checkpoint consistency."""

from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from infra.glue.lab06 import json_write
from pipelines.bronze.bronze_data import Json, dump, read_json
from pipelines.bronze.lab05 import Bucket, aws


def dispatch(plan: Json, resources: Json, state: Path, step: str, request: Json, expected: str) -> Json:
    name = f"{plan['run_id']}-{step}"
    intent = state / (step + "-dispatch.json")
    detail = {"run_id": plan["run_id"], "request_id": name, **request}
    if not intent.exists():
        with intent.open("xb") as handle:
            handle.write(dump(detail))
        sent = json_write("events", "put-events", {"Entries": [{
            "Source": "mobility.lab10", "DetailType": "manifest.ready", "Detail": json.dumps(detail),
            "EventBusName": resources["bus"],
        }]})
        (state / (step + "-event.json")).write_bytes(dump(sent))
        if sent["FailedEntryCount"]:
            raise ValueError(f"EventBridge rejected {step}")
    elif read_json(intent) != detail:
        raise ValueError("Existing intent differs from the approved scenario")
    deadline = monotonic() + 530
    outcome = state / (step + "-execution.json")
    matched = read_json(outcome)["executionArn"] if outcome.exists() else None
    while monotonic() < deadline:
        executions = (
            [{"executionArn": matched}] if matched else aws(
                "stepfunctions", "list-executions", "--state-machine-arn", resources["workflow"],
                "--max-items", "12",
            )["executions"]
        )
        for record in executions:
            execution = aws("stepfunctions", "describe-execution", "--execution-arn", record["executionArn"])
            event = json.loads(execution["input"])
            if event.get("detail", {}).get("request_id") != name:
                continue
            matched = record["executionArn"]
            outcome.write_bytes(dump(execution))
            if execution["status"] in {"RUNNING", "PENDING_REDRIVE"}:
                break
            if execution["status"] != expected:
                raise ValueError(f"{step} finished with {execution['status']}. See the private execution record.")
            return execution
        sleep(5)
    raise ValueError(f"Timed out waiting for {step}. Resume with the same state directory.")


def checkpoint(plan: Json, bucket: Bucket) -> tuple[Json, str]:
    with TemporaryDirectory() as path:
        target = Path(path) / "checkpoint"
        metadata = bucket.call("get-object", "--key", plan["prefix"] + "checkpoint.json", str(target))
        if metadata.get("ServerSideEncryption") != "AES256":
            raise ValueError("Checkpoint must use SSE-S3")
        return read_json(target), metadata["ETag"]


def failed_attempt(execution: Json, state: Path) -> str:
    history = aws("stepfunctions", "get-execution-history", "--execution-arn", execution["executionArn"])
    (state / "failure-history.json").write_bytes(dump(history))
    for event in history["events"]:
        details = event.get("stateEnteredEventDetails", {})
        if details.get("name") == "NotifyFailure":
            failure = json.loads(details["input"])
            if "Simulated failure before checkpoint promotion" not in json.dumps(failure["error"]):
                raise ValueError("The failure was not the planned promotion fault")
            return failure["work"]["result"]["attempt"]
    raise ValueError("Failure did not reach the SNS notification state")


def notice(resources: Json, plan: Json, state: Path) -> None:
    path = state / "failure-notice.json"
    if path.exists():
        return
    deadline = monotonic() + 60
    while monotonic() < deadline:
        messages = aws("sqs", "receive-message", "--queue-url", resources["queue"],
                       "--wait-time-seconds", "8", "--max-number-of-messages", "5").get("Messages", [])
        for message in messages:
            sns = json.loads(message["Body"])
            body = json.loads(sns["Message"])
            if sns["TopicArn"] == resources["topic"] and body["detail"]["request_id"] == plan["run_id"] + "-failure":
                path.write_bytes(dump({"TopicArn": sns["TopicArn"], "MessageId": sns["MessageId"], "body": body}))
                return
    raise ValueError("SNS notification did not reach the dedicated SQS queue")


def publication_checks(plan: Json, resources: Json, bucket: Bucket, state: Path) -> Json:
    base, delta = (plan["digests"][key] for key in ("base", "delta"))
    earlier, later = plan["days"]
    dispatch(plan, resources, state, "baseline", {"manifest_sha256": base}, "SUCCEEDED")
    evidence = state / "baseline-checkpoint.json"
    if evidence.exists():
        saved = read_json(evidence)
        initial, revision = saved["checkpoint"], saved["etag"]
    else:
        initial, revision = checkpoint(plan, bucket)
        if initial["processed"] != [base] or {day: item["silver"] for day, item in initial["days"].items()} != {
            earlier: 6, later: 1,
        }:
            raise ValueError("Base checkpoint did not reconcile")
        evidence.write_bytes(dump({"checkpoint": initial, "etag": revision}))
    duplicate = dispatch(plan, resources, state, "duplicate", {"manifest_sha256": base}, "SUCCEEDED")
    if json.loads(duplicate["output"])["action"] != "skip":
        raise ValueError("Duplicate event did not skip the work")
    failure = dispatch(plan, resources, state, "failure", {"manifest_sha256": delta, "simulate_failure": True}, "FAILED")
    attempt = failed_attempt(failure, state)
    notice(resources, plan, state)
    evidence = state / "unchanged-after-failure.json"
    if not evidence.exists():
        if checkpoint(plan, bucket) != (initial, revision):
            raise ValueError("A failed promotion changed the visible checkpoint")
        evidence.write_bytes(dump({"etag": revision}))
    dispatch(plan, resources, state, "resume", {"manifest_sha256": delta, "resume_attempt": attempt}, "SUCCEEDED")
    current, etag = checkpoint(plan, bucket)
    observed = current["days"][earlier]
    diesel = observed["fleet"]["diesel-bus-001"]
    if (
        etag == revision or current["processed"] != [base, delta] or current["days"][later] != initial["days"][later]
        or observed["attempt"] != attempt or observed["input"] != 9 or observed["silver"] != 7
        or observed["duplicate"] != 2 or observed["quarantine"] != 0 or diesel["sample_count"] != 4
        or Decimal(diesel["avg_speed_kmh"]) != Decimal("31.5")
        or Decimal(diesel["observed_distance_km"]) != Decimal("0.2")
    ):
        raise ValueError("Resumed late-event checkpoint differs from expectations")
    runs = aws("glue", "get-job-runs", "--job-name", resources["job"], "--max-items", "8")["JobRuns"]
    if len(runs) != 2 or any(run["JobRunState"] != "SUCCEEDED" for run in runs):
        raise ValueError("Expected only the two planned Glue computations")
    (state / "job-runs.json").write_bytes(dump({"runs": runs}))
    (state / "final-checkpoint.json").write_bytes(dump(current))
    return {"events": 4, "glue_runs": 2, "published_rows": sum(row["silver"] for row in current["days"].values()),
            "unaffected_date": later, "late_date": earlier, "diesel": diesel,
            "dpu_seconds": sum(run.get("DPUSeconds", 0) for run in runs)}
