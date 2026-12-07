"""Prepare bounded Bronze batches and inspect their original contents."""

from collections import Counter
import csv
from datetime import date, datetime, timezone
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
from typing import Any
from zipfile import ZipFile, ZipInfo

SAMPLES = Path(__file__).resolve().parents[2] / "data/samples/lab05"
MAX_BYTES = 5 * 1024**2
REGISTRY = {
    "operators": ("operator_id", "name"),
    "vehicles": ("operator_id", "vehicle_id", "vehicle_type", "propulsion_type", "capacity"),
    "routes": ("operator_id", "route_id", "name"),
}
GTFS = ("agency", "stops", "routes", "trips", "stop_times", "calendar_dates")
TELEMETRY_KEY = re.compile(
    r"bronze/telemetry/arrival_date=\d{4}-\d{2}-\d{2}/hour=(?:[01]\d|2[0-3])/[\w-]+\.gz\Z",
    re.ASCII,
)
Json = dict[str, Any]


def sha256(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def dump(value: Json) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def read_json(path: Path) -> Json:
    return json.loads(path.read_bytes())


def batch_objects(batch: str, day: str) -> dict[str, tuple[str, str]]:
    if not re.fullmatch(r"[a-z0-9]{6,24}", batch) or day != date.fromisoformat(day).isoformat():
        raise ValueError("Invalid batch ID or UTC ingestion date")
    suffix = f"ingestion_date={day}/batch_id={batch}"
    objects = {
        dataset: (f"bronze/registry/{dataset}/{suffix}/{dataset}.csv", f"{dataset}.csv")
        for dataset in REGISTRY
    }
    objects["gtfs"] = (f"bronze/gtfs/feed_id=mobility-demo/{suffix}/feed.zip", "feed.zip")
    return objects


def validate_manifest(manifest: Json) -> None:
    if manifest["schema_version"] != "1.0.0" or not re.fullmatch(
        r"mobility-data-space-lab-us-east-2-[a-z0-9-]+", manifest["bucket"],
    ):
        raise ValueError("Unsupported manifest version or bucket")
    expected = batch_objects(manifest["batch_id"], manifest["ingestion_date"])
    datasets: Counter[str] = Counter()
    keys: set[str] = set()
    total = 0
    for entry in manifest["objects"]:
        dataset, key, size = entry["dataset"], entry["key"], entry["size_bytes"]
        if (
            key in keys or type(size) is not int or not 0 < size <= MAX_BYTES
            or not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"])
        ):
            raise ValueError("Invalid or duplicate object identity in manifest")
        if dataset == "telemetry":
            if not TELEMETRY_KEY.fullmatch(key) or entry["source"] != "lab04-firehose":
                raise ValueError("Unexpected telemetry key or source")
        elif dataset not in expected or (key, entry["source"]) != expected[dataset]:
            raise ValueError("Unexpected batch key or source")
        keys.add(key)
        datasets[dataset] += 1
        total += size
    if total > MAX_BYTES or len(keys) > 20 or not datasets["telemetry"]:
        raise ValueError("Manifest requires telemetry and at most 20 objects / 5 MiB total")
    if any(datasets[dataset] != 1 for dataset in expected):
        raise ValueError("Manifest requires one object for each batch dataset")


def describe(dataset: str, key: str, source: str, body: bytes) -> Json:
    return {
        "dataset": dataset, "key": key, "source": source,
        "size_bytes": len(body), "sha256": sha256(body),
    }


def verify_bytes(entry: Json, body: bytes) -> None:
    if len(body) != entry["size_bytes"] or sha256(body) != entry["sha256"]:
        raise ValueError(f"Object size or SHA-256 mismatch for {entry['dataset']}")


def fixture_feed() -> bytes:
    output = io.BytesIO()
    with ZipFile(output, "w") as archive:
        for table in sorted(GTFS):
            filename = f"{table}.txt"
            archive.writestr(ZipInfo(filename), (SAMPLES / "gtfs" / filename).read_bytes())
    return output.getvalue()


def rows(body: bytes, columns: tuple[str, ...] | None = None) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(body.decode("utf-8"), newline=""), strict=True)
    if columns and reader.fieldnames != list(columns):
        raise ValueError("Unexpected CSV header")
    data = list(reader)
    if not data or any(None in row or None in row.values() for row in data):
        raise ValueError("Empty or malformed CSV")
    return data


def registry_ids(rows_: list[dict[str, str]], *columns: str) -> set[tuple[str, ...]]:
    keys = {tuple(row[column] for column in columns) for row in rows_}
    if len(keys) != len(rows_) or any(not all(key) for key in keys):
        raise ValueError("Empty or duplicate registry key")
    return keys


def inspect_feed(body: bytes) -> dict[str, int]:
    with ZipFile(io.BytesIO(body)) as archive:
        names = archive.namelist()
        if sorted(names) != sorted(f"{table}.txt" for table in GTFS):
            raise ValueError("Unexpected files in demo GTFS ZIP")
        if sum(info.file_size for info in archive.infolist()) > MAX_BYTES:
            raise ValueError("Uncompressed GTFS files exceed limit")
        tables = {table: rows(archive.read(f"{table}.txt")) for table in GTFS}
    agencies = registry_ids(tables["agency"], "agency_id")
    stops = registry_ids(tables["stops"], "stop_id")
    routes = registry_ids(tables["routes"], "route_id")
    trips = registry_ids(tables["trips"], "trip_id")
    services = {row["service_id"] for row in tables["calendar_dates"] if row["exception_type"] == "1"}
    if any((row["agency_id"],) not in agencies for row in tables["routes"]):
        raise ValueError("GTFS route refers to an unknown agency")
    if any((row["route_id"],) not in routes or row["service_id"] not in services for row in tables["trips"]):
        raise ValueError("GTFS trip refers to an unknown route or service")
    visits: Counter[str] = Counter()
    registry_ids(tables["stop_times"], "trip_id", "stop_sequence")
    for row in tables["stop_times"]:
        trip = row["trip_id"]
        if (trip,) not in trips or (row["stop_id"],) not in stops:
            raise ValueError("GTFS stop time refers to an unknown trip or stop")
        visits[trip] += 1
    if any(visits[trip] < 2 for (trip,) in trips):
        raise ValueError("Every demo GTFS trip needs at least two stop times")
    return {table: len(records) for table, records in tables.items()}


def inspect_batch(samples: dict[str, bytes]) -> Json:
    tables = {name: rows(samples[name], columns) for name, columns in REGISTRY.items()}
    operators = registry_ids(tables["operators"], "operator_id")
    for dataset in ("vehicles", "routes"):
        keys = registry_ids(tables[dataset], "operator_id", f"{dataset[:-1]}_id")
        if any((operator,) not in operators for operator, _ in keys):
            raise ValueError(f"Unknown operator in {dataset}")
    return {
        "registry_rows": {name: len(records) for name, records in tables.items()},
        "gtfs_rows": inspect_feed(samples["gtfs"]),
    }


def inspect_telemetry(body: bytes, counts: Counter[str]) -> None:
    with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
        data = stream.read(MAX_BYTES + 1)
    if not data.endswith(b"\n") or len(data) > MAX_BYTES:
        raise ValueError("Incomplete or oversized telemetry NDJSON")
    for line in data.split(b"\n")[:-1]:
        record = json.loads(line.decode("utf-8"))
        event = record["payload"]
        timestamp = event["event_time"]
        if not timestamp.endswith("Z"):
            raise ValueError("Expected a UTC event timestamp")
        datetime.fromisoformat(timestamp[:-1] + "+00:00")
        if type(record["ingestion_time"]) is not int or record["ingestion_time"] <= 0:
            raise ValueError("Expected a positive IoT ingestion timestamp")
        counts[event["event_id"]] += 1


def prepare(
    plan: Json, evidence_path: Path, output: Path, batch: str, inputs: Path | None = None,
) -> Json:
    day = datetime.now(timezone.utc).date().isoformat()
    objects = batch_objects(batch, day)
    root = inputs if inputs is not None else SAMPLES
    samples = {dataset: (root / f"{dataset}.csv").read_bytes() for dataset in REGISTRY}
    samples["gtfs"] = (root / "feed.zip").read_bytes() if inputs is not None else fixture_feed()
    summary = inspect_batch(samples)
    manifest: Json = {"schema_version": "1.0.0", "bucket": plan["bucket"],
                      "batch_id": batch, "ingestion_date": day, "objects": []}
    reconciliation = read_json(evidence_path / "reconciliation.json")
    counts: Counter[str] = Counter()
    for item in reconciliation["objects"]:
        name = item["file"]
        if not re.fullmatch(r"bronze-[1-9]\d*\.ndjson\.gz", name):
            raise ValueError("Unexpected Lab 04 evidence filename")
        body = (evidence_path / name).read_bytes()
        if len(body) != item["bytes"]:
            raise ValueError("Lab 04 evidence size differs")
        inspect_telemetry(body, counts)
        manifest["objects"].append(describe("telemetry", item["key"], "lab04-firehose", body))
    if counts != reconciliation["received"] or reconciliation["missing"] or reconciliation["additional"]:
        raise ValueError("Lab 04 telemetry evidence does not reconcile")
    for dataset, (key, name) in objects.items():
        manifest["objects"].append(describe(dataset, key, name, samples[dataset]))
    validate_manifest(manifest)

    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for dataset, (_, name) in objects.items():
        (output / name).write_bytes(samples[dataset])
    (output / "manifest.json").write_bytes(dump(manifest))
    return {**summary, "objects": len(manifest["objects"]), "telemetry_records": counts.total()}
