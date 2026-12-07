"""Publish a bounded MQTT scenario and reconcile the delivered Bronze records."""

from collections import Counter
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import re
from typing import Any
from uuid import uuid4

from .__main__ import log
from .iot_mqtt import open_session
from .iot_plan import REGION
from .iot_verify import encode, scenario

MAX_OBJECT_BYTES = 2 * 1024 * 1024


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def write_json(path: Path, value: object) -> None:
    with path.open("x", encoding="utf-8") as output:
        json.dump(value, output, indent=2)
        output.write("\n")


def read_json(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def make_manifest(source: dict[str, Any]) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    excluded = None
    for delivery in scenario(source["run_id"], source["observer"]["topics"]):
        record = {
            "topic": delivery.mqtt_topic,
            "payload": {**delivery.payload, "event_id": str(uuid4())},
        }
        if delivery.mqtt_topic.endswith("/telemetry"):
            records.append(record)
        elif excluded is None:
            excluded = record
    if len(records) != 6 or excluded is None:
        raise ValueError("Expected six telemetry events and an event outside the rule filter.")
    return {"expected": [*records, records[0]], "excluded": excluded}


def publish(
    source: dict[str, Any], directory: Path, ca: Path, manifest: dict[str, Any], evidence: Path
) -> dict[str, datetime]:
    endpoint = (directory / "endpoint.txt").read_text(encoding="utf-8").strip()
    if not re.fullmatch(rf"[a-z0-9]+-ats\.iot\.{REGION}\.amazonaws\.com", endpoint):
        raise ValueError("Invalid Lab 03 IoT ATS endpoint.")
    sent = {}
    with (evidence / "pubacks.ndjson").open("x", encoding="utf-8") as acknowledgments:
        for vehicle in source["vehicles"]:
            client_id = vehicle["client_id"]
            with open_session(endpoint, client_id, ca, directory / client_id) as session:
                for record in [*manifest["expected"], manifest["excluded"]]:
                    payload = record["payload"]
                    if (payload["operator_id"], payload["vehicle_id"]) != (
                        vehicle["operator_id"], vehicle["vehicle_id"]
                    ):
                        continue
                    event_id = payload["event_id"]
                    started = utc_now()
                    session.publish(record["topic"], encode(payload))
                    sent.setdefault(event_id, started)
                    receipt = {
                        "event_id": event_id, "mqtt_topic": record["topic"],
                        "publish_time": started.isoformat(), "puback_time": utc_now().isoformat(),
                    }
                    acknowledgments.write(json.dumps(receipt) + "\n")
                    acknowledgments.flush()
                    log("firehose_mqtt_puback", **receipt)
    return sent


def json_kind(value: Any) -> type:
    return float if type(value) in (int, float) else type(value)


def same_json(left: Any, right: Any) -> bool:
    if json_kind(left) is not json_kind(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(same_json(value, right[key]) for key, value in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(same_json(a, b) for a, b in zip(left, right))
    return left == right


def count_records(file: Path, manifest: dict[str, Any]) -> Counter[str]:
    expected = {entry["payload"]["event_id"]: entry for entry in manifest["expected"]}
    excluded = manifest["excluded"]["payload"]["event_id"]
    with gzip.open(file, "rb") as compressed:
        data = compressed.read(MAX_OBJECT_BYTES + 1)
    if not data or len(data) > MAX_OBJECT_BYTES or not data.endswith(b"\n"):
        raise ValueError("Expected bounded GZIP data ending with an LF.")
    counts: Counter[str] = Counter()
    for line in data[:-1].split(b"\n"):
        envelope = json.loads(line.decode("utf-8"))
        if not isinstance(envelope, dict) or not isinstance(envelope.get("payload"), dict):
            raise ValueError("Expected one Bronze envelope and object payload per line.")
        payload = envelope["payload"]
        event_id = payload.get("event_id")
        if event_id == excluded:
            raise ValueError("The out-of-filter MQTT event appeared in Bronze telemetry.")
        if not isinstance(event_id, str) or event_id not in expected:
            raise ValueError(f"Unexpected Bronze event ID: {event_id!r}.")
        origin = expected[event_id]
        topic = origin["topic"]
        _, _, operator_id, vehicle_id, _ = topic.split("/")
        ingestion_time = envelope.get("ingestion_time")
        if (
            envelope.get("mqtt_topic") != topic
            or envelope.get("topic_operator_id") != operator_id
            or envelope.get("topic_vehicle_id") != vehicle_id
            or type(ingestion_time) is not int
            or ingestion_time <= 0
            or not same_json(payload, origin["payload"])
        ):
            raise ValueError(f"Bronze envelope or payload differs for {event_id}.")
        counts[event_id] += 1
    return counts
