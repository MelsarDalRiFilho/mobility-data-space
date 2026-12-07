"""Verify Lab 04 routing, reconciliation and safety checks without AWS."""

from collections import Counter
import gzip
import json

import pytest

from mobility_simulator import firehose_lab
from mobility_simulator.firehose_lab import AwsError
from mobility_simulator.firehose_plan import build_plan
from mobility_simulator.firehose_verify import count_records, make_manifest
from mobility_simulator.iot_plan import make_plan

SOURCE = make_plan("123456789012", "test03")
BUCKET = "mobility-data-space-lab-us-east-2-test04"


def test_plan_routes_only_two_telemetry_topics_and_limits_role_access():
    plan = build_plan(SOURCE, BUCKET, "test04")
    rule = plan["topic_rule"]
    action = rule["actions"][0]["firehose"]
    assert rule["ruleDisabled"] and not action["batchMode"]
    assert action["separator"] == "\n"
    assert all((topic in rule["sql"]) == topic.endswith("/telemetry") for topic in SOURCE["observer"]["topics"])
    role = plan["roles"]["mobility-lab04-test04-iot"]
    assert role["trust"]["Statement"][0]["Condition"]["ArnEquals"]["aws:SourceArn"] == plan["rule_arn"]
    assert role["policy"]["Statement"][0]["Resource"] == plan["stream_arn"]
    assert plan["destination"]["CompressionFormat"] == "GZIP"


def envelope(record):
    _, _, operator, vehicle, _ = record["topic"].split("/")
    return {
        "payload": record["payload"], "mqtt_topic": record["topic"],
        "topic_operator_id": operator, "topic_vehicle_id": vehicle, "ingestion_time": 1_765_123_456_789,
    }


def test_reconciliation_preserves_duplicate_and_reads_all_fields(tmp_path):
    manifest = make_manifest(SOURCE)
    expected = Counter(entry["payload"]["event_id"] for entry in manifest["expected"])
    body = "".join(json.dumps(envelope(entry)) + "\n" for entry in manifest["expected"])
    file = tmp_path / "batch.gz"
    file.write_bytes(gzip.compress(body.encode()))
    assert count_records(file, manifest) == expected
    assert len(expected) == 6
    assert sorted(expected.values()) == [1, 1, 1, 1, 1, 2]


@pytest.mark.parametrize("flaw, message", [
    ("excluded", "out-of-filter"),
    ("topic", "envelope or payload"),
    ("boolean", "envelope or payload"),
    ("payload", "envelope or payload"),
    ("blank", "Expecting value"),
    ("no_lf", "ending with an LF"),
])
def test_reconciliation_rejects_invalid_objects(tmp_path, flaw, message):
    manifest = make_manifest(SOURCE)
    origin = manifest["excluded"] if flaw == "excluded" else manifest["expected"][0]
    record = envelope(origin)
    if flaw == "topic":
        record["topic_operator_id"] = "other"
    if flaw == "boolean":
        record["ingestion_time"] = True
    if flaw == "payload":
        record["payload"] = {**record["payload"], "speed_kmh": -1}
    terminator = {"no_lf": "", "blank": "\n\n"}.get(flaw, "\n")
    file = tmp_path / "batch.gz"
    file.write_bytes(gzip.compress((json.dumps(record) + terminator).encode()))
    with pytest.raises(ValueError, match=message):
        count_records(file, manifest)


def test_absence_requires_not_found(monkeypatch):
    def denied(*args):
        raise AwsError("An error occurred (AccessDenied) when calling GetRole")
    monkeypatch.setattr(firehose_lab, "aws", denied)
    with pytest.raises(AwsError, match="AccessDenied"):
        firehose_lab.ensure_absent("iam", "get-role", code="NoSuchEntity")


def test_verify_disables_rule_if_publication_fails(tmp_path, monkeypatch):
    plan = build_plan(SOURCE, BUCKET, "test04")
    firehose_lab.write_json(tmp_path / "plan.json", plan)
    (tmp_path / "provisioned").touch()
    ca = tmp_path / "ca.pem"
    ca.touch()
    changes = []

    def publish_failure(*args):
        raise TimeoutError("MQTT connection timed out")

    monkeypatch.setattr(firehose_lab, "aws", lambda service, operation, *args, **kwargs: changes.append(operation))
    monkeypatch.setattr(firehose_lab, "describe_stream", lambda plan: {})
    monkeypatch.setattr(firehose_lab, "check_stream", lambda stream, plan: None)
    monkeypatch.setattr(firehose_lab, "get_rule", lambda plan, *, disabled: {"ruleDisabled": disabled})
    monkeypatch.setattr(firehose_lab, "eligible_objects", lambda plan: {})
    monkeypatch.setattr(firehose_lab, "publish", publish_failure)
    monkeypatch.setattr(firehose_lab, "sleep", lambda seconds: None)
    with pytest.raises(TimeoutError, match="MQTT connection"):
        firehose_lab.verify(plan, SOURCE, tmp_path, tmp_path, ca)
    assert changes == ["enable-topic-rule", "disable-topic-rule"]
