from copy import deepcopy
import gzip
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from infra.athena import lab07, query_plan
from infra.glue.catalog_plan import build_plan as glue_plan
from pipelines.bronze.bronze_data import SAMPLES, batch_objects, describe


@pytest.fixture
def plan(tmp_path: Path):
    bucket, batch, day = "mobility-data-space-lab-us-east-2-example", "batch01", "2026-12-07"
    inventory = {"account": "123456789012", "bucket": bucket, "region": "us-east-2"}
    event = {"event_id": "one", "operator_id": "operator-01", "vehicle_id": "diesel-bus-001",
             "route_id": "route-01", "speed_kmh": 12.25}
    record = {"payload": event, "ingestion_time": 10}
    body = gzip.compress((json.dumps(record) + "\n").encode() * 2)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "bronze-1.ndjson.gz").write_bytes(body)
    entries = [describe("telemetry", f"bronze/telemetry/arrival_date={day}/hour=02/first.gz", "lab04-firehose", body)]
    for dataset, (key, filename) in batch_objects(batch, day).items():
        source = b"demo ZIP" if dataset == "gtfs" else (SAMPLES / filename).read_bytes()
        (tmp_path / filename).write_bytes(source)
        entries.append(describe(dataset, key, filename, source))
    manifest = {"bucket": bucket, "schema_version": "1.0.0",
                "ingestion_date": day, "batch_id": batch, "objects": entries}
    catalog = glue_plan(manifest, inventory, "test06")
    return query_plan.build_plan(inventory, manifest, catalog, tmp_path, evidence, "test07")


def test_plan_uses_workgroup_cap_and_validates_duplicate_preserving_queries(plan):
    config = plan["group_config"]
    assert config["BytesScannedCutoffPerQuery"] == 10 * 1024**2
    assert config["EnforceWorkGroupConfiguration"] is True
    assert config["ResultConfiguration"]["OutputLocation"].endswith("/athena-results/lab07/test07/")
    queries = {query["name"]: query for query in plan["queries"]}
    assert len(queries) == 8
    assert queries["json_summary"]["expected"] == queries["parquet_summary"]["expected"] == [["2", "1", "1", "24.500"]]
    assert queries["route_activity"]["expected"] == [["operator-01", "Mobility Demo North", "route-01", "1", "12.250"]]
    assert "external_location" not in queries["create_parquet"]["sql"]
    assert "PARTITION (arrival_date='2026-12-07', hour='02')" in queries["register_partitions"]["sql"]


def test_request_only_reuses_identical_statement_submission(plan):
    query = plan["queries"][0]
    request = lab07.query_request(plan, query)
    assert request == lab07.query_request(deepcopy(plan), deepcopy(query))
    assert request["ResultReuseConfiguration"] == {"ResultReuseByAgeConfiguration": {"Enabled": False}}
    changed = lab07.query_request(plan, {**query, "sql": query["sql"] + "\n-- revised"})
    assert request["ClientRequestToken"] != changed["ClientRequestToken"]


def test_failed_query_keeps_terminal_evidence(tmp_path, monkeypatch):
    evidence = tmp_path / "failed-execution.json"
    execution = {"Status": {"State": "FAILED", "StateChangeReason": "sample error"}}
    monkeypatch.setattr(lab07, "aws", Mock(return_value={"QueryExecution": execution}))
    with pytest.raises(ValueError, match="sample error"):
        lab07.await_query("query-id", evidence)
    assert json.loads(evidence.read_text()) == execution


def test_pruning_requires_empty_result_and_zero_scan(plan):
    query = next(query for query in plan["queries"] if query["name"] == "pruned_empty")
    lab07.verify_result(plan, query, [["0"]], 0)
    with pytest.raises(ValueError, match="scanned data"):
        lab07.verify_result(plan, query, [["0"]], 20)
    with pytest.raises(ValueError, match="Unexpected Athena results"):
        lab07.verify_result(plan, query, [["7"]], 0)


def test_explain_requires_partition_values_in_execution_plan(plan):
    query = next(query for query in plan["queries"] if query["name"] == "explain_partition")
    lab07.verify_result(plan, query, [["arrival_date:string:PARTITION_KEY [[2026-12-07]]\nhour:string:PARTITION_KEY"]], 0)
    with pytest.raises(ValueError, match="planned arrival dates"):
        lab07.verify_result(plan, query, [["arrival_date:string:PARTITION_KEY\nhour:string:PARTITION_KEY"]], 0)
