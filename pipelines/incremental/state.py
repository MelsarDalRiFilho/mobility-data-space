"""Validate incremental manifests and build immutable publication candidates."""

from datetime import date
import json
import re
from typing import Any

Json = dict[str, Any]
VERSION = "1.0.0"
MAX_BYTES = 5 * 1024**2
MAX_RECORDS = 2000
MAX_DAYS = 32
MAX_MANIFESTS = 32
OUTPUTS = ("silver", "fleet_daily_kpi", "route_activity_daily")
DIGEST = re.compile(r"[0-9a-f]{64}")
ATTEMPT = re.compile(r"[A-Za-z0-9_-]{1,80}")


def encode(data: Json) -> bytes:
    return (json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode()


def empty_checkpoint() -> Json:
    return {"schema_version": VERSION, "processed": [], "days": {}}


def input_entries(manifest: Json, prefix: str) -> dict[str, list[Json]]:
    if manifest["schema_version"] != VERSION or not 0 < len(manifest["objects"]) <= MAX_DAYS:
        raise ValueError("Unsupported or empty manifest")
    groups: dict[str, list[Json]] = {}
    keys: set[str] = set()
    for entry in manifest["objects"]:
        day, key, size = entry["event_date"], entry["key"], entry["size_bytes"]
        if (
            date.fromisoformat(day).isoformat() != day
            or not re.fullmatch(re.escape(f"{prefix}inputs/event_date={day}/") + r"[a-z0-9-]+\.ndjson", key)
            or key in keys
            or type(size) is not int or not 0 < size <= MAX_BYTES
            or not DIGEST.fullmatch(entry["sha256"])
        ):
            raise ValueError("Invalid or duplicate manifest object")
        groups.setdefault(day, []).append(entry)
        keys.add(key)
    return groups


def plan_work(checkpoint: Json, etag: str, manifest: Json, digest: str, attempt: str, prefix: str) -> Json | None:
    if checkpoint["schema_version"] != VERSION or not ATTEMPT.fullmatch(attempt) or not DIGEST.fullmatch(digest):
        raise ValueError("Invalid checkpoint, digest or attempt")
    if digest in checkpoint["processed"]:
        return None
    new = input_entries(manifest, prefix)
    if len(checkpoint["processed"]) >= MAX_MANIFESTS or len(new.keys() | checkpoint["days"].keys()) > MAX_DAYS:
        raise ValueError("Experiment exceeds the checkpoint capacity")
    rebuilt = {}
    for day, entries in sorted(new.items()):
        existing = checkpoint["days"].get(day, {}).get("inputs", [])
        by_key = {item["key"]: item for item in existing}
        for entry in entries:
            original = by_key.setdefault(entry["key"], entry)
            if entry != original:
                raise ValueError("Manifest changes an immutable Bronze object")
        rebuilt[day] = list(by_key.values())
    if sum(entry["size_bytes"] for entries in rebuilt.values() for entry in entries) > MAX_BYTES:
        raise ValueError("Experiment exceeds the per-job input size")
    return {"schema_version": VERSION, "etag": etag, "digest": digest, "attempt": attempt, "days": rebuilt}


def publication(prefix: str, checkpoint: Json, work: Json, report: Json) -> Json:
    if report["attempt"] != work["attempt"] or report["days"].keys() != work["days"].keys():
        raise ValueError("Staged report does not cover the planned work")
    if len(checkpoint["processed"]) >= MAX_MANIFESTS:
        raise ValueError("Experiment exceeds the checkpoint capacity")
    days = checkpoint["days"].copy()
    base = f"{prefix}attempts/{work['attempt']}/"
    for day, metrics in report["days"].items():
        counts = [metrics[key] for key in ("input", "silver", "duplicate", "quarantine")]
        if (
            any(type(count) is not int or count < 0 for count in counts)
            or counts[0] != sum(counts[1:])
            or counts[1] > len(set(metrics["event_ids"]))
        ):
            raise ValueError("Staged report does not reconcile")
        outputs = metrics["outputs"]
        if counts[1] == 0 and outputs:
            raise ValueError("An empty Silver date cannot contain fact files")
        if counts[1] > 0 and set(outputs) != set(OUTPUTS):
            raise ValueError("Staged report omits products")
        for product, key in outputs.items():
            pattern = re.escape(f"{base}{product}/event_date={day}/") + r"part-[A-Za-z0-9._-]+\.parquet"
            if not re.fullmatch(pattern, key):
                raise ValueError("Staged product is outside the attempt's partition")
        days[day] = {**metrics, "inputs": work["days"][day], "attempt": work["attempt"]}
    observed: dict[str, str] = {}
    for day, entry in days.items():
        for event_id in entry["event_ids"]:
            if observed.setdefault(event_id, day) != day:
                raise ValueError("An event ID appears in different UTC dates")
    return {"schema_version": VERSION, "processed": [*checkpoint["processed"], work["digest"]], "days": days}
