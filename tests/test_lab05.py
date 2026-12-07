from collections import Counter
from copy import deepcopy
import gzip
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from pipelines.bronze import bronze_data as data
from pipelines.bronze import lab05


def prepared(tmp_path: Path) -> tuple[data.Json, Path]:
    payload = {"event_id": "demo", "event_time": "2026-12-06T23:59:59Z"}
    record = {"payload": payload, "ingestion_time": 1796601600000}
    body = gzip.compress((json.dumps(record) + "\n").encode() * 2)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "bronze-1.ndjson.gz").write_bytes(body)
    (evidence / "reconciliation.json").write_bytes(data.dump({
        "received": {"demo": 2}, "missing": {}, "additional": {},
        "objects": [{
            "key": "bronze/telemetry/arrival_date=2026-12-07/hour=00/data.gz",
            "file": "bronze-1.ndjson.gz", "bytes": len(body),
        }],
    }))
    state = tmp_path / "state"
    result = data.prepare({"bucket": "mobility-data-space-lab-us-east-2-demo"}, evidence, state, "demo01")
    assert result["telemetry_records"] == 2
    assert result["gtfs_rows"]["stop_times"] == 4
    return data.read_json(state / "manifest.json"), state


def test_prepare_pins_bytes_and_rejects_wrong_key(tmp_path):
    manifest, state = prepared(tmp_path)
    data.validate_manifest(manifest)
    csv_entry = next(entry for entry in manifest["objects"] if entry["dataset"] == "operators")
    body = (state / "operators.csv").read_bytes()
    data.verify_bytes(csv_entry, body)
    with pytest.raises(ValueError, match="SHA-256"):
        data.verify_bytes(csv_entry, body.replace(b"North", b"South"))
    csv_entry["key"] = "bronze/registry/operators/unauthorized.csv"
    with pytest.raises(ValueError, match="Unexpected batch key"):
        data.validate_manifest(manifest)


def test_replay_preserves_duplicate_records(tmp_path):
    manifest, state = prepared(tmp_path)
    bucket = Mock()
    bodies = {
        "telemetry": (tmp_path / "evidence/bronze-1.ndjson.gz").read_bytes(),
        "manifest": (state / "manifest.json").read_bytes(),
    }
    bodies.update({dataset: (state / filename).read_bytes()
                   for dataset, (_, filename) in data.batch_objects("demo01", manifest["ingestion_date"]).items()})
    bucket.read.side_effect = lambda entry, _: bodies[entry["dataset"]]
    result = lab05.replay(bucket, manifest, state)
    assert (result["telemetry_records"], result["unique_event_ids"], result["duplicates"]) == (2, 1, 1)
    with pytest.raises(ValueError, match="Incomplete"):
        data.inspect_telemetry(gzip.compress(b"{}"), Counter())


def test_existing_upload_must_match_original(tmp_path):
    path = tmp_path / "source"
    path.write_bytes(b"abc")
    entry = data.describe("operators", "key", "source", path.read_bytes())
    bucket = lab05.Bucket("bucket", "account")
    bucket.call = Mock(side_effect=lab05.AwsError("(PreconditionFailed) when calling"))
    bucket.read = Mock(side_effect=ValueError("checksum mismatch"))
    with pytest.raises(ValueError, match="checksum mismatch"):
        bucket.upload(entry, path, tmp_path / "download")
    assert ("--if-none-match", "*") == bucket.call.call_args.args[5:7]
    bucket.read.assert_called_once()


def test_publish_checks_batch_before_any_cloud_io(tmp_path):
    manifest, state = prepared(tmp_path)
    (state / "operators.csv").write_bytes(b"corrupt")
    bucket = Mock()
    with pytest.raises(ValueError, match="SHA-256"):
        lab05.publish(bucket, manifest, state)
    assert bucket.mock_calls == []


def test_lifecycle_preserves_existing_configuration(tmp_path):
    existing = {"ID": "existing", "Status": "Enabled",
                "Filter": {"Prefix": "existing/"}, "Expiration": {"Days": 42}}
    earlier = {"Rules": [existing], "TransitionDefaultMinimumObjectSize": "varies_by_storage_class"}
    later = deepcopy(earlier)
    later["Rules"].append(lab05.RULE)
    bucket = Mock()
    bucket.lifecycle.side_effect = [earlier, earlier, later]
    result = lab05.lifecycle(bucket, tmp_path)
    assert result == {"rule_status": "Disabled", "previous_rules": 1, "result_rules": 2}
    assert data.read_json(tmp_path / "lifecycle-before.json") == earlier
    assert data.read_json(tmp_path / "lifecycle-proposed.json") == {"Rules": later["Rules"]}
    assert data.read_json(tmp_path / "lifecycle-after.json") == later
    assert bucket.call.call_args.args[-2:] == ("--transition-default-minimum-object-size", "varies_by_storage_class")


def test_lifecycle_stops_if_configuration_changes(tmp_path):
    bucket = Mock()
    bucket.lifecycle.side_effect = [{}, {"Rules": [{"ID": "concurrent"}]}]
    with pytest.raises(ValueError, match="changed during inspection"):
        lab05.lifecycle(bucket, tmp_path)
    bucket.call.assert_not_called()


def test_lifecycle_retry_does_not_write(tmp_path):
    active = {"Rules": [lab05.RULE]}
    bucket = Mock()
    bucket.lifecycle.return_value = active
    assert lab05.lifecycle(bucket, tmp_path)["result_rules"] == 1
    bucket.call.assert_not_called()
