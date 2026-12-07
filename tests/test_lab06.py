from copy import deepcopy
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from infra.glue import catalog_plan, lab06
from pipelines.bronze.bronze_data import batch_objects, describe, read_json


@pytest.fixture
def plan():
    bucket = "mobility-data-space-lab-us-east-2-example"
    inventory = {"account": "123456789012", "bucket": bucket, "region": "us-east-2"}
    day, batch = "2026-12-07", "batch01"
    telemetry = "bronze/telemetry/arrival_date=2026-12-07/hour=02/"
    entries = [describe("telemetry", telemetry + filename, "lab04-firehose", b"data")
               for filename in ("first.gz", "second.gz")]
    entries.extend(describe(dataset, key, source, b"data")
                   for dataset, (key, source) in batch_objects(batch, day).items())
    manifest = {"bucket": bucket, "schema_version": "1.0.0",
                "ingestion_date": day, "batch_id": batch, "objects": entries}
    return catalog_plan.build_plan(manifest, inventory, "test06")


def test_plan_derives_partitions_and_matches_payload_contract(plan):
    assert set(plan["tables"]) == {"telemetry", "operators", "vehicles", "routes"}
    telemetry = plan["partitions"]["telemetry"]
    assert len(telemetry) == 1
    assert telemetry[0]["Values"] == ["2026-12-07", "02"]
    assert plan["partitions"]["vehicles"][0]["Values"] == ["2026-12-07", "batch01"]
    assert plan["tables"]["vehicles"]["Parameters"]["skip.header.line.count"] == "1"
    fields = catalog_plan.field_types(plan["tables"]["telemetry"])
    assert fields["ingestion_time"] == "bigint" and fields["payload.event_time"] == "string"
    properties = set(read_json(Path("schemas/v1/vehicle_message.json"))["properties"])
    properties.update(read_json(Path("schemas/v1/vehicle_telemetry.json"))["properties"])
    assert {name.removeprefix("payload.") for name in fields if name.startswith("payload.")} == properties


def test_crawler_is_scoped_to_telemetry_and_discovery_database(plan):
    assert plan["crawler"]["Targets"] == {"S3Targets": [{"Path": f"s3://{plan['bucket']}/bronze/telemetry"}]}
    assert "Schedule" not in plan["crawler"]
    assert json.loads(plan["crawler"]["Configuration"])["CreatePartitionIndex"] is False
    policy = json.dumps(plan["policy"])
    assert plan["discovery"] in policy and plan["declared"] not in policy
    assert all(name not in policy for name in ("s3:PutObject", "glue:Delete", "iam:PassRole"))


def test_comparison_reports_nested_changes_without_requiring_field_order(plan):
    telemetry = plan["tables"]["telemetry"]
    inferred = deepcopy(telemetry)
    payload = inferred["StorageDescriptor"]["Columns"][-1]
    payload["Type"] = payload["Type"].replace("passenger_count:bigint", "passenger_count:int")
    payload["Type"] = payload["Type"].replace(",trip_id:string", "")
    payload["Type"] = payload["Type"].replace(">", ",unknown:string>")
    assert catalog_plan.compare_schema(telemetry, inferred) == {
        "missing_in_inferred": ["payload.trip_id"], "extra_in_inferred": ["payload.unknown"],
        "type_differences": {"payload.passenger_count": {"declared": "bigint", "inferred": "int"}},
    }


def test_batch_partition_errors_stop_provisioning(plan, monkeypatch):
    monkeypatch.setattr(lab06, "optional", Mock(return_value={}))
    monkeypatch.setattr(lab06, "aws", Mock(return_value={"Partitions": []}))
    writes = Mock(side_effect=[{}, {"Errors": [{"ErrorDetail": {"ErrorCode": "AccessDeniedException"}}]}])
    monkeypatch.setattr(lab06, "json_write", writes)
    with pytest.raises(ValueError, match="per-partition failures"):
        lab06.ensure_tables(plan)
    assert writes.call_count == 2


def test_crawler_creation_retries_role_propagation_only(plan, monkeypatch):
    monkeypatch.setattr(lab06, "optional", Mock(return_value={}))
    sleep = Mock()
    monkeypatch.setattr(lab06, "sleep", sleep)
    propagation = lab06.AwsError(
        "(InvalidInputException) when calling CreateCrawler: Service is unable to assume provided role"
    )
    invalid = lab06.AwsError("(InvalidInputException) when calling CreateCrawler: invalid target")
    create = Mock(side_effect=[propagation, invalid])
    monkeypatch.setattr(lab06, "json_write", create)
    with pytest.raises(lab06.AwsError, match="invalid target"):
        lab06.ensure_crawler(plan)
    sleep.assert_called_once_with(8)
    assert create.call_count == 2


def test_crawler_start_never_repeats_after_ambiguous_response(plan, tmp_path, monkeypatch):
    crawler = {**plan["crawler"], "State": "READY", "Role": plan["role"]}
    aws = Mock(side_effect=[{"Crawler": crawler}, lab06.AwsError("transport error"), {"Crawler": crawler}])
    monkeypatch.setattr(lab06, "aws", aws)
    monkeypatch.setattr(lab06, "list_crawls", Mock(return_value=[]))
    with pytest.raises(lab06.AwsError):
        lab06.start(plan, tmp_path)
    with pytest.raises(FileExistsError):
        lab06.start(plan, tmp_path)
    assert aws.call_count == 3


def test_verify_run_reads_glue_success_state(plan, tmp_path, monkeypatch):
    (tmp_path / "start-intent.json").write_text("{}")
    run = {"State": "COMPLETED", "DPUHour": 0.34}
    monkeypatch.setattr(lab06, "list_crawls", Mock(return_value=[run]))
    assert lab06.verify_run(plan, tmp_path) == run
    assert read_json(tmp_path / "crawl.json") == run
