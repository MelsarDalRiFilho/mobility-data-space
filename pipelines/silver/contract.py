"""Validate the bounded Bronze batch and prepare typed telemetry rows."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
import gzip
import io
import json

from infra.glue.catalog_plan import PAYLOAD_COLUMNS
from mobility_simulator.contracts import Contracts
from pipelines.bronze.bronze_data import MAX_BYTES, REGISTRY, Json, registry_ids, rows, verify_bytes

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MAX_INGESTION_MS = 253402300799999
FIELDS = {
    **PAYLOAD_COLUMNS,
    "event_time": "timestamp",
    "ingestion_time": "timestamp",
    "mqtt_topic": "string",
    "source_key": "string",
    "source_line": "bigint",
    "batch_id": "string",
    "run_id": "string",
}
SILVER_FIELDS = {
    **FIELDS,
    "operator_name": "string",
    "route_name": "string",
    "vehicle_capacity": "int",
    "ingestion_lag_ms": "bigint",
}
QUARANTINE_FIELDS = {
    "source_key": "string", "source_line": "bigint", "raw_record": "string",
    "event_id": "string", "batch_id": "string", "run_id": "string", "error_code": "string",
}


def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("Duplicate JSON property")
    return data


def parse_delivery(raw: bytes, source: Json, contracts: Contracts) -> Json:
    record = {**source, "raw_record": raw.decode("utf-8", errors="backslashreplace")}
    try:
        envelope = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
    except (ValueError, RecursionError):
        return {**record, "error_code": "MALFORMED_JSON"}
    if not isinstance(envelope, dict):
        return {**record, "error_code": "INVALID_ENVELOPE"}
    payload = envelope.get("payload")
    ingestion = envelope.get("ingestion_time")
    if isinstance(payload, dict) and isinstance(payload.get("event_id"), str):
        record["event_id"] = payload["event_id"]
    if (
        not {"payload", "ingestion_time", "mqtt_topic", "topic_operator_id", "topic_vehicle_id"} <= envelope.keys()
        or type(ingestion) is not int or not 0 <= ingestion <= MAX_INGESTION_MS
    ):
        return {**record, "error_code": "INVALID_ENVELOPE"}
    if not isinstance(payload, dict) or contracts.errors("vehicle_telemetry", payload):
        return {**record, "error_code": "INVALID_PAYLOAD"}
    operator, vehicle = payload["operator_id"], payload["vehicle_id"]
    topic = f"mobility/v1/{operator}/{vehicle}/telemetry"
    if (envelope["mqtt_topic"], envelope["topic_operator_id"], envelope["topic_vehicle_id"]) != (
        topic, operator, vehicle,
    ):
        return {**record, "error_code": "INVALID_ENVELOPE"}
    try:
        typed = {
            key: float(payload[key]) if kind == "double" and payload[key] is not None else payload[key]
            for key, kind in PAYLOAD_COLUMNS.items()
        }
        if typed["passenger_count"] is not None:
            typed["passenger_count"] = int(typed["passenger_count"])
            if typed["passenger_count"] >= 2**63:
                raise ValueError("Passenger count exceeds bigint")
        typed["event_id"] = typed["event_id"].lower()
        fingerprint = json.dumps(typed, sort_keys=True, separators=(",", ":"), allow_nan=False)
        whole, _, fraction = payload["event_time"][:-1].partition(".")
        typed["event_time"] = datetime.fromisoformat(f"{whole}.{fraction[:6]:0<6}+00:00")
    except (OverflowError, ValueError):
        return {**record, "error_code": "INVALID_PAYLOAD"}
    return {
        **record, **typed, "payload_key": fingerprint, "mqtt_topic": topic,
        "ingestion_time": EPOCH + timedelta(milliseconds=ingestion),
    }


def registries(samples: dict[str, bytes]) -> dict[str, list[Json]]:
    tables = {name: rows(samples[name], fields) for name, fields in REGISTRY.items()}
    operators = registry_ids(tables["operators"], "operator_id")
    for name in ("vehicles", "routes"):
        keys = registry_ids(tables[name], "operator_id", f"{name[:-1]}_id")
        if any((operator,) not in operators for operator, _ in keys):
            raise ValueError(f"Unknown operator in {name} registry")
    for row in tables["vehicles"]:
        row["capacity"] = int(row["capacity"])
        if (
            not 0 < row["capacity"] < 2**31
            or row["vehicle_type"] not in {"bus", "train"}
            or row["propulsion_type"] not in {"electric", "diesel"}
        ):
            raise ValueError("Invalid vehicle registry row")
    if any(not row["name"].strip() for name in ("operators", "routes") for row in tables[name]):
        raise ValueError("Missing registry name")
    return tables


def load_batch(
    manifest: Json, run_id: str, fetch: Callable[[Json], bytes], contracts: Contracts,
) -> tuple[list[Json], dict[str, list[Json]]]:
    records: list[Json] = []
    samples: dict[str, bytes] = {}
    remaining = MAX_BYTES
    for entry in manifest["objects"]:
        body = fetch(entry)
        verify_bytes(entry, body)
        dataset = entry["dataset"]
        if dataset != "telemetry":
            if dataset in REGISTRY:
                samples[dataset] = body
            continue
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
            data = stream.read(remaining + 1)
        if len(data) > remaining or not data.endswith(b"\n"):
            raise ValueError("Telemetry exceeds the decompressed batch limit or lacks final LF")
        remaining -= len(data)
        for number, raw in enumerate(data.split(b"\n")[:-1], start=1):
            records.append(parse_delivery(raw, {
                "source_key": entry["key"], "source_line": number,
                "batch_id": manifest["batch_id"], "run_id": run_id,
            }, contracts))
    if not records:
        raise ValueError("Empty telemetry batch")
    return records, registries(samples)
