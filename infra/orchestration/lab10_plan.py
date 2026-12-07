"""Prepare frozen artifacts, fixtures and resource names for Lab 10."""

from copy import deepcopy
from datetime import datetime, timedelta
import gzip
import io
import json
from pathlib import Path
import re
from typing import Literal
from uuid import NAMESPACE_URL, uuid5
from zipfile import ZipFile

from infra.glue.silver_plan import MODULES, PACKAGES, ROOT, archive
from pipelines.bronze.bronze_data import MAX_BYTES, REGISTRY, Json, describe, read_json, sha256, validate_manifest, verify_bytes
from pipelines.incremental.state import VERSION, empty_checkpoint, encode

SOURCES = ROOT / "pipelines/incremental"
POLICY_NAME = "mobility-lab10"
NAMES = ("job", "controller", "consumer", "workflow", "events", "notices", "stream", "direct", "kinesis")


def write_artifact(state: Path, prefix: str, key: str, body: bytes) -> Json:
    target = state / key
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    target.write_bytes(body)
    return describe("lab10", prefix + key, key, body)


def bundles(directory: Path, wheels: Path) -> None:
    libraries = sorted(wheels.glob("*.whl"))
    if not libraries:
        raise ValueError("The job needs the verified Glue 5.0 wheels from LAB 08")
    modules = {
        "pipelines/incremental/__init__.py": b"",
        **{f"pipelines/incremental/{name}.py": (SOURCES / f"{name}.py").read_bytes()
           for name in ("control", "state", "storage")},
        "pipelines/__init__.py": b"",
    }
    archive(directory / "lambda.zip", modules)
    for name in MODULES:
        modules[name.removeprefix("simulator/src/")] = (ROOT / name).read_bytes()
    modules.update({f"{name}/__init__.py": b"" for name in (*PACKAGES, "pipelines/gold", "gold_sql")})
    modules["pipelines/gold/metrics.py"] = (ROOT / "pipelines/gold/metrics.py").read_bytes()
    modules["gold_sql/intervals.sql"] = (ROOT / "sql/analytics/lab09/intervals.sql").read_bytes()
    modules.update({f"silver_schemas/{file.name}": file.read_bytes() for file in (ROOT / "schemas/v1").glob("*.json")})
    archive(directory / "job.zip", modules)
    archive(directory / "requirements.gluewheels.zip", {f"wheels/{item.name}": item.read_bytes() for item in libraries})
    (directory / "job.py").write_bytes((SOURCES / "lab10_job.py").read_bytes())
    with ZipFile(directory / "job.zip") as job:
        if job.testzip():
            raise ValueError("Invalid Glue job archive")


def date_of(record: Json) -> str:
    return datetime.fromisoformat(record["payload"]["event_time"].replace("Z", "+00:00")).date().isoformat()


def fixture_records(telemetry: bytes) -> tuple[list[Json], list[Json]]:
    with gzip.GzipFile(fileobj=io.BytesIO(telemetry)) as stream:
        body = stream.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES or not body.endswith(b"\n"):
        raise ValueError("Invalid archived telemetry")
    base = [json.loads(line) for line in body.splitlines()]
    ids = {entry["payload"]["event_id"] for entry in base}
    days = {date_of(entry) for entry in base}
    if len(base) != 7 or len(ids) != 6 or len(days) != 1:
        raise ValueError("Expected the reconciled Lab 04 baseline")
    diesel = sorted((entry for entry in base if entry["payload"]["propulsion_type"] == "diesel"),
                    key=lambda row: row["payload"]["event_time"])
    distinct = list({entry["payload"]["event_time"]: entry for entry in diesel}.values())
    if len(distinct) != 3:
        raise ValueError("Expected three diesel samples")
    last = distinct[-1]
    base_ingestion = max(entry["ingestion_time"] for entry in base)
    next_day = deepcopy(last)
    instant = datetime.fromisoformat(last["payload"]["event_time"].replace("Z", "+00:00"))
    next_day["payload"].update(event_id=str(uuid5(NAMESPACE_URL, "mobility-lab10-next-day")),
                               event_time=(instant + timedelta(days=1)).isoformat().replace("+00:00", "Z"))
    next_day["ingestion_time"] = base_ingestion + 1
    retry = deepcopy(distinct[0])
    retry["ingestion_time"] = base_ingestion + 2
    late = deepcopy(last)
    late["ingestion_time"] = base_ingestion + 3
    late["payload"].update(event_id=str(uuid5(NAMESPACE_URL, "mobility-lab10-late")),
                           event_time=(instant - timedelta(seconds=5)).isoformat().replace("+00:00", "Z"),
                           odometer_km=0.15, operating_hours=0.00417, fuel_consumed_l=0.063, speed_kmh=18)
    return [*base, next_day], [retry, late]


def prepare(
    directory: Path, run_id: str, source: Path, manifest_path: Path, telemetry_path: Path, wheels: Path,
    *, lab: Literal["10", "12"] = "10",
) -> Json:
    if not re.fullmatch(r"[a-z0-9]{6,16}", run_id):
        raise ValueError("Run ID must contain 6–16 lowercase ASCII letters or digits")
    prior = read_json(source / "plan.json")
    prior_job = read_json(source / "job-run.json")
    manifest = read_json(manifest_path)
    validate_manifest(manifest)
    account, bucket = prior["account"], prior["bucket"]
    if not re.fullmatch(r"\d{12}", account) or bucket != manifest["bucket"] or prior_job["JobRunState"] != "SUCCEEDED":
        raise ValueError("Source inventory differs from the validated LAB 08")
    verify_bytes(prior["manifest"], manifest_path.read_bytes())
    entries = [row for row in manifest["objects"] if row["dataset"] == "telemetry"]
    if len(entries) != 1:
        raise ValueError("Expected a single Lab 04 object")
    telemetry = telemetry_path.read_bytes()
    verify_bytes(entries[0], telemetry)
    baseline, delta = fixture_records(telemetry)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    frozen = directory / "artifacts"
    frozen.mkdir(mode=0o700)
    bundles(frozen, wheels)
    prefix = f"lab-tests/{lab}/{run_id}/"
    resources = {name: f"mobility-lab{lab}-{run_id}-{name}" for name in NAMES}
    artifacts = [
        describe("lab10", f"{prefix}scripts/{name}", name, (frozen / name).read_bytes())
        for name in ("lambda.zip", "job.py", "job.zip", "requirements.gluewheels.zip")
    ]
    registry = {}
    for entry in manifest["objects"]:
        name = entry["dataset"]
        if name in REGISTRY:
            body = (manifest_path.parent / entry["source"]).read_bytes()
            verify_bytes(entry, body)
            reference = write_artifact(frozen, prefix, f"registry/{name}.csv", body)
            registry[name] = reference
            artifacts.append(reference)
    artifacts.append(write_artifact(frozen, prefix, "registry.json", encode(registry)))
    digests = {}
    for name, rows in (("base", baseline), ("delta", delta)):
        objects = []
        for day in sorted({date_of(row) for row in rows}):
            data = b"".join(encode(row) for row in rows if date_of(row) == day)
            entry = write_artifact(frozen, prefix, f"inputs/event_date={day}/{name}.ndjson", data)
            artifacts.append(entry)
            objects.append({**entry, "event_date": day})
        content = encode({"schema_version": VERSION, "objects": objects})
        digests[name] = sha256(content)
        artifacts.append(write_artifact(frozen, prefix, f"manifests/{digests[name]}.json", content))
    (directory / "replay.ndjson").write_bytes(b"".join(encode(row) for row in (*baseline, *delta)))
    init = write_artifact(frozen, prefix, "checkpoint.json", encode(empty_checkpoint()))
    plan = {
        "run_id": run_id, "account": account, "bucket": bucket, "prefix": prefix,
        "resources": resources, "artifacts": artifacts, "initial_checkpoint": init,
        "digests": digests, "days": sorted({date_of(row) for row in baseline}),
        "replay_sha256": sha256((directory / "replay.ndjson").read_bytes()),
    }
    if lab == "12":
        plan["lab"] = lab
    (directory / "plan.json").write_bytes(encode(plan))
    return plan
