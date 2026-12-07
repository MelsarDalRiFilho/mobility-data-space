"""Contract, behavior and CLI tests for the local vehicle simulator."""

from collections import Counter, defaultdict
from dataclasses import replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

from mobility_simulator.config import SimulationConfig, load_config
from mobility_simulator.contracts import Contracts
from mobility_simulator.simulation import simulate
from mobility_simulator.vehicles import PROFILES

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "simulator" / "config" / "lab02.json"


@pytest.fixture(scope="module")
def contracts() -> Contracts:
    return Contracts()


@pytest.fixture
def settings(contracts: Contracts) -> SimulationConfig:
    base = load_config(EXAMPLE, contracts)
    operator = replace(base.operators[0], routes=("route-01",), fleet=dict.fromkeys(PROFILES, 1))
    return replace(
        base, operators=(operator,), fault_probability=0, invalid_probability=0,
        duplicate_probability=0, delay_probability=0,
    )


def test_reference_fleet_matches_plan(contracts: Contracts) -> None:
    config = load_config(EXAMPLE, contracts)
    assert len(config.operators) == 3
    assert sum(len(operator.routes) for operator in config.operators) == 20
    assert {kind: sum(o.fleet[kind] for o in config.operators) for kind in PROFILES} == {
        "diesel_bus": 60, "electric_bus": 30, "electric_train": 10,
    }


def test_reproducible_with_seed(settings: SimulationConfig, contracts: Contracts) -> None:
    config = replace(settings, invalid_probability=0.35, delay_probability=0.6, duplicate_probability=0.4)
    first = list(simulate(config, contracts))
    assert list(simulate(config, contracts)) == first
    assert list(simulate(replace(config, seed=config.seed + 1), contracts)) != first
    assert any(record.validation_errors for record in first)
    assert any(not record.validation_errors for record in first)


def test_telemetry_reflects_vehicle_operation(settings: SimulationConfig, contracts: Contracts) -> None:
    vehicles = defaultdict(list)
    for record in simulate(settings, contracts):
        assert record.dataset == "vehicle_telemetry"
        assert not record.validation_errors
        payload = record.payload
        assert record.sent_time == payload["event_time"]
        assert record.mqtt_topic == f"mobility/v1/{payload['operator_id']}/{payload['vehicle_id']}/telemetry"
        vehicles[payload["vehicle_id"]].append(payload)

    assert len(vehicles) == 3
    profiles = {f"{kind.replace('_', '-')}-001": profile for kind, profile in PROFILES.items()}
    for vehicle_id, rows in vehicles.items():
        profile = profiles[vehicle_id]
        assert len(rows) == 12
        assert {row["door_state"] for row in rows} == {"closed", "open"}
        assert {(row["vehicle_type"], row["propulsion_type"]) for row in rows} == {
            (profile.vehicle_type, profile.propulsion_type)
        }
        assert all(0 <= row["passenger_count"] <= profile.capacity for row in rows)
        assert all((row["speed_kmh"] == 0) == (row["door_state"] == "open") for row in rows)
        fuel_field = "fuel_consumed_l" if profile.propulsion_type == "diesel" else "energy_consumed_kwh"
        unused_field = "energy_consumed_kwh" if profile.propulsion_type == "diesel" else "fuel_consumed_l"
        assert all(row[unused_field] is None for row in rows)
        for field in ("odometer_km", "operating_hours", fuel_field):
            values = [row[field] for row in rows]
            assert values == sorted(values)
            assert values[-1] > values[0]

    last_event = datetime.fromisoformat(rows[-1]["event_time"].replace("Z", "+00:00"))
    assert last_event == settings.start_time + timedelta(seconds=110)


def test_faults_use_distinct_ids_and_events_topic(settings: SimulationConfig, contracts: Contracts) -> None:
    rows = list(simulate(replace(settings, fault_probability=1), contracts))
    assert Counter(row.dataset for row in rows) == {"vehicle_telemetry": 36, "vehicle_events": 36}
    assert len({row.payload["event_id"] for row in rows}) == len(rows)
    for row in rows:
        assert not row.validation_errors
        if row.dataset == "vehicle_events":
            assert row.mqtt_topic.endswith("/events")
            assert row.payload["event_type"] == "fault"
            assert row.payload["fault_code"]


def test_duplicate_keeps_invalid_payload_and_id(settings: SimulationConfig, contracts: Contracts) -> None:
    config = replace(settings, invalid_probability=1, duplicate_probability=1, fault_probability=1)
    grouped = defaultdict(list)
    for row in simulate(config, contracts):
        grouped[row.payload["event_id"]].append(row)
    assert len(grouped) == 72
    for original, copy in grouped.values():
        assert not original.is_duplicate and copy.is_duplicate
        assert original.payload == copy.payload
        assert original.validation_errors == copy.validation_errors
        assert original.validation_errors
        assert original.sent_time < copy.sent_time


def test_delayed_delivery_drains_queue_and_reorders_events(
    settings: SimulationConfig, contracts: Contracts
) -> None:
    config = replace(settings, delay_probability=1, max_delay_seconds=45)
    rows = list(simulate(config, contracts))
    event_times = [row.payload["event_time"] for row in rows]
    send_times = [row.sent_time for row in rows]
    assert len(rows) == 36
    assert send_times == sorted(send_times)
    assert event_times != sorted(event_times)
    assert all(row.payload["event_time"] < row.sent_time for row in rows)
    end = config.start_time + timedelta(seconds=config.duration_seconds)
    assert datetime.fromisoformat(send_times[-1].replace("Z", "+00:00")) > end


@pytest.mark.parametrize(("field", "value"), [
    ("event_time", "2026-02-31T12:00:00Z"),
    ("event_time", "2026-12-06T12:00:00+00:00"),
    ("event_id", "invalid"),
    ("schema_version", "2.0.0"),
    ("route_id", None),
    ("longitude_deg", None),
    ("speed_kmh", -1),
    ("speed_kmh", True),
    ("undeclared", 1),
])
def test_schema_rejects_bad_telemetry(
    field: str, value: Any, settings: SimulationConfig, contracts: Contracts
) -> None:
    sample = next(simulate(settings, contracts)).payload
    assert contracts.errors("vehicle_telemetry", {**sample, field: value})


@pytest.mark.parametrize(("field", "value"), [
    ("interval_seconds", 0),
    ("delay_probability", 1.1),
    ("invalid_probability", float("nan")),
    ("start_time", "2026-02-31T12:00:00Z"),
    ("operators", []),
])
def test_invalid_config_is_rejected(
    field: str, value: Any, tmp_path: Path, contracts: Contracts
) -> None:
    config = json.loads(EXAMPLE.read_text())
    config[field] = value
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(path, contracts)


def test_json_integer_and_fractional_timestamp_normalization(tmp_path: Path, contracts: Contracts) -> None:
    raw = json.loads(EXAMPLE.read_text())
    raw.update(start_time="2026-12-06T12:00:00.1Z", duration_seconds=10.0, seed=42.0)
    raw["operators"][0]["fleet"]["diesel_bus"] = 20.0
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = load_config(path, contracts)
    assert config.start_time.microsecond == 100000
    assert isinstance(config.seed, int)
    assert isinstance(config.operators[0].fleet["diesel_bus"], int)
    assert next(simulate(config, contracts)).payload["event_time"] == "2026-12-06T12:00:00.100000Z"


def run_cli(config: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "mobility_simulator", "--config", str(config), *args],
        env={**os.environ, "PYTHONPATH": str(ROOT / "simulator" / "src")},
        capture_output=True, text=True, check=False, cwd=ROOT, timeout=20,
    )


def test_cli_keeps_ndjson_and_logs_separate(tmp_path: Path) -> None:
    raw = json.loads(EXAMPLE.read_text())
    raw["duration_seconds"] = 10
    config = tmp_path / "settings.json"
    config.write_text(json.dumps(raw), encoding="utf-8")
    first = run_cli(config)
    assert first.returncode == 0, first.stderr
    stats = json.loads(first.stderr)
    rows = [json.loads(line) for line in first.stdout.splitlines()]
    assert stats["event"] == "simulation_completed"
    assert stats["records"] == len(rows)
    assert stats["invalid"] == sum(bool(row["validation_errors"]) for row in rows)
    assert stats["duplicates"] == sum(row["is_duplicate"] for row in rows)

    target = tmp_path / "output.ndjson"
    assert run_cli(config, "--output", str(target)).returncode == 0
    assert target.read_text(encoding="utf-8") == first.stdout
    assert run_cli(config, "--output", str(target)).returncode == 1
    assert target.read_text(encoding="utf-8") == first.stdout


def test_cli_rejects_invalid_configuration_before_creating_output(tmp_path: Path) -> None:
    raw = json.loads(EXAMPLE.read_text())
    raw["operators"].append(raw["operators"][0])
    config = tmp_path / "settings.json"
    config.write_text(json.dumps(raw), encoding="utf-8")
    target = tmp_path / "output.ndjson"
    run = run_cli(config, "--output", str(target))
    assert run.returncode == 1
    assert "Operator IDs must be unique" in run.stderr
    assert not target.exists()
