"""Exercise the Silver reconciliation and output using a local Spark session."""

from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
from uuid import UUID

import pytest
from pyspark.sql import SparkSession

from infra.glue.silver_plan import ARTIFACT_NAMES, build_plan
from mobility_simulator.contracts import Contracts
from pipelines.bronze.bronze_data import REGISTRY, batch_objects, describe, dump, rows
from pipelines.silver.contract import load_batch, registries
from pipelines.silver.transform import publish

SAMPLES = Path("data/samples/lab05")


def delivery(number: int, **changes: object) -> dict:
    return {
        "mqtt_topic": "mobility/v1/operator-01/diesel-bus-001/telemetry",
        "topic_operator_id": "operator-01", "topic_vehicle_id": "diesel-bus-001",
        "ingestion_time": 1796611487624,
        "payload": {
            "event_id": str(UUID(int=number)), "schema_version": "1.0.0", "event_time": "2026-12-06T12:00:00Z",
            "operator_id": "operator-01", "vehicle_id": "diesel-bus-001", "vehicle_type": "bus",
            "propulsion_type": "diesel", "route_id": "route-01", "trip_id": "trip-01",
            "latitude_deg": None, "longitude_deg": None, "speed_kmh": 36, "odometer_km": 0,
            "operating_hours": 0, "engine_temperature_c": 68, "fuel_consumed_l": 0,
            "energy_consumed_kwh": None, "passenger_count": 2, "door_state": "closed",
            **changes,
        },
    }


def test_reconcile_and_read_parquet_and_quarantine(tmp_path: Path) -> None:
    later = delivery(1, speed_kmh=36.0)
    later["ingestion_time"] += 1000
    bad_topic = delivery(8)
    bad_topic["topic_operator_id"] = "operator-02"
    data = [
        later, delivery(1), delivery(2), delivery(2, speed_kmh=37), delivery(3, speed_kmh="36"),
        delivery(4, passenger_count=61), delivery(5, route_id="missing"), delivery(6, route_id=None, trip_id=None),
        bad_topic, delivery(9, event_time="2026-12-05T23:59:59.1Z"), delivery(10, speed_kmh=float("inf")),
    ]
    body = gzip.compress(b"\n".join(json.dumps(x).encode() for x in data) + b"\n{bad\n")
    sources = {"telemetry": body, **{name: (SAMPLES / f"{name}.csv").read_bytes() for name in REGISTRY}}
    entries = [describe(name, f"{name}.txt", "fixture", contents) for name, contents in sources.items()]
    records, registry = load_batch(
        {"batch_id": "batch08demo", "objects": entries}, "test08demo", lambda entry: sources[entry["dataset"]],
        Contracts(),
    )
    spark = SparkSession.builder.master("local[2]").appName("lab08-test").config("spark.ui.enabled", "false").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        quarantine = tmp_path / "quarantine.ndjson"
        output = str(tmp_path / "silver")
        result = publish(spark, records, registry, output, quarantine.write_bytes, lambda frame: frame)
        assert result == {
            "input": 12, "silver": 3, "duplicates": 1, "quarantine": 8,
            "quarantine_codes": {
                "CONFLICTING_EVENT_ID": 2, "INVALID_PAYLOAD": 2, "CAPACITY_EXCEEDED": 1, "UNKNOWN_ROUTE": 1,
                "INVALID_ENVELOPE": 1, "MALFORMED_JSON": 1,
            },
            "partitions": {"2026-12-05": 1, "2026-12-06": 2},
        }
        silver = {row.event_id: row for row in spark.read.parquet(output).collect()}
        winner = silver[str(UUID(int=1))]
        assert winner.source_line == 2
        assert winner.event_time == datetime(2026, 12, 6, 12, tzinfo=timezone.utc).astimezone().replace(tzinfo=None)
        assert (winner.speed_kmh, winner.vehicle_capacity, winner.route_name) == (36.0, 60, "North Connector")
        assert winner.ingestion_lag_ms > 0
        assert silver[str(UUID(int=6))].route_name is None
        assert silver[str(UUID(int=9))].event_time.microsecond == 100_000
        assert len(list(tmp_path.glob("silver/event_date=*/*.parquet"))) == 2
        rejected = [json.loads(line) for line in quarantine.read_text().splitlines()]
        assert [row["source_line"] for row in rejected] == [3, 4, 5, 6, 7, 9, 11, 12]
        assert rejected[-1]["raw_record"] == "{bad"
    finally:
        spark.stop()


def test_duplicate_registry_key_fails_before_spark() -> None:
    samples = {name: (SAMPLES / f"{name}.csv").read_bytes() for name in REGISTRY}
    assert len(rows(samples["vehicles"])) == 2
    samples["vehicles"] += samples["vehicles"].splitlines(keepends=True)[1]
    with pytest.raises(ValueError, match="duplicate registry key"):
        registries(samples)


def test_frozen_artifact_order_round_trips_through_plan(tmp_path: Path) -> None:
    day, batch_id = "2026-12-07", "batch08demo"
    inventory = {
        "account": "123456789012", "region": "us-east-2", "bucket": "mobility-data-space-lab-us-east-2-example",
    }
    source = tmp_path / "manifest.json"
    entries = [
        describe("telemetry", f"bronze/telemetry/arrival_date={day}/hour=02/demo.gz", "lab04-firehose", b"telemetry"),
        *(describe(name, key, filename, b"registry") for name, (key, filename) in batch_objects(batch_id, day).items()),
    ]
    manifest = {
        "schema_version": "1.0.0", "bucket": inventory["bucket"], "ingestion_date": day,
        "batch_id": batch_id, "objects": entries,
    }
    source.write_bytes(dump(manifest))
    artifacts = {name: tmp_path / name for name in ARTIFACT_NAMES}
    for path in artifacts.values():
        path.write_bytes(path.name.encode())
    plan = build_plan(manifest, source, inventory, "test08demo", artifacts)
    recorded = json.loads(dump(plan))
    restored = {name: tmp_path / name for name in recorded["artifacts"]}
    assert build_plan(manifest, source, inventory, "test08demo", restored) == recorded
