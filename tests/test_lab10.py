"""Cover Lab 10 snapshot identity, late events and staging safeguards."""

from collections import Counter
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

from infra.orchestration.lab10_plan import date_of, fixture_records
from infra.orchestration.streaming import compare_s3
from mobility_simulator.contracts import Contracts
from mobility_simulator.firehose_verify import make_manifest
from mobility_simulator.iot_plan import make_plan
from pipelines.bronze.bronze_data import REGISTRY, sha256
from pipelines.gold.metrics import fact
from pipelines.incremental.state import VERSION, empty_checkpoint, encode, plan_work, publication
from pipelines.silver.contract import SILVER_FIELDS, parse_delivery, registries
from pipelines.silver.transform import classify

PREFIX = "lab-tests/10/example/"
FIRST, SECOND = "2026-12-06", "2026-12-07"
BASE, DELTA = "1" * 64, "2" * 64


def entry(day, name):
    return {"event_date": day, "key": f"{PREFIX}inputs/event_date={day}/{name}.ndjson",
            "size_bytes": 25, "sha256": "f" * 64}


def manifest(*items):
    return {"schema_version": VERSION, "objects": list(items)}


def detail(day, attempt, identity, count=1):
    return {"input": count, "silver": count, "duplicate": 0, "quarantine": 0,
            "event_ids": [identity], "outputs": {
                product: f"{PREFIX}attempts/{attempt}/{product}/event_date={day}/part-file.parquet"
                for product in ("silver", "fleet_daily_kpi", "route_activity_daily")
            }}


def test_duplicate_manifest_skips_and_late_event_only_rebuilds_affected_day():
    empty = empty_checkpoint()
    base = plan_work(empty, '"empty"', manifest(entry(FIRST, "base"), entry(SECOND, "base")), BASE, "first", PREFIX)
    first = publication(PREFIX, empty, base, {"attempt": "first", "days": {
        FIRST: detail(FIRST, "first", "event-1"), SECOND: detail(SECOND, "first", "event-2"),
    }})
    assert plan_work(first, '"first"', manifest(entry(FIRST, "base")), BASE, "repeat", PREFIX) is None
    work = plan_work(first, '"first"', manifest(entry(FIRST, "late")), DELTA, "delta", PREFIX)
    assert work["etag"] == '"first"'
    assert work["days"] == {FIRST: [entry(FIRST, "base"), entry(FIRST, "late")]}
    revised = publication(PREFIX, first, work, {"attempt": "delta", "days": {FIRST: detail(FIRST, "delta", "event-3")}})
    assert revised["days"][SECOND] == first["days"][SECOND]
    assert revised["processed"] == [BASE, DELTA]
    assert first["processed"] == [BASE]


def test_manifest_rewrites_and_cross_day_ids_are_rejected():
    empty = empty_checkpoint()
    work = plan_work(empty, '"zero"', manifest(entry(FIRST, "base"), entry(SECOND, "base")), BASE, "a", PREFIX)
    report = {"attempt": "a", "days": {FIRST: detail(FIRST, "a", "1"), SECOND: detail(SECOND, "a", "2")}}
    checkpoint = publication(PREFIX, empty, work, report)
    with pytest.raises(ValueError, match="immutable"):
        plan_work(checkpoint, '"a"', manifest({**entry(FIRST, "base"), "size_bytes": 27}), DELTA, "b", PREFIX)
    delta = plan_work(checkpoint, '"a"', manifest(entry(SECOND, "late")), DELTA, "b", PREFIX)
    with pytest.raises(ValueError, match="different UTC dates"):
        publication(PREFIX, checkpoint, delta, {"attempt": "b", "days": {SECOND: detail(SECOND, "b", "1")}})


def test_incomplete_or_outside_staging_cannot_be_promoted():
    checkpoint = empty_checkpoint()
    work = plan_work(checkpoint, '"zero"', manifest(entry(FIRST, "base")), BASE, "a", PREFIX)
    result = detail(FIRST, "a", "1")
    result["outputs"]["silver"] = result["outputs"]["silver"].replace("/attempts/a/", "/attempts/b/")
    with pytest.raises(ValueError, match="outside"):
        publication(PREFIX, checkpoint, work, {"attempt": "a", "days": {FIRST: result}})
    with pytest.raises(ValueError, match="does not reconcile"):
        publication(PREFIX, checkpoint, work, {"attempt": "a", "days": {FIRST: {**result, "input": 2}}})


def test_workflow_separates_compute_resume_and_failure_notification():
    definition = json.loads(Path("infra/orchestration/workflow.json").read_text())
    states = definition["States"]
    assert states["PlannedAction"]["Choices"][0]["Next"] == "AlreadyPublished"
    assert states["PlannedAction"]["Choices"][1]["Next"] == "Promote"
    assert states["Prepare"]["Parameters"]["Payload"]["attempt.$"] == "$$.Execution.Name"
    assert states["Compute"]["Resource"] == "arn:aws:states:::glue:startJobRun.sync"
    assert states["Promote"]["Catch"][0]["Next"] == "NotifyFailure"


def test_delivery_reconciliation_accepts_firehose_output_without_final_lf(tmp_path):
    lines = [b'{"record":1}', b'{"record":2}']
    start = datetime(2026, 12, 7, tzinfo=timezone.utc)
    content = gzip.compress(b"\n".join(lines))

    class Bucket:
        def call(self, operation, *args):
            if operation == "list-objects-v2":
                if args[1].endswith("errors/"):
                    return {}
                return {"Contents": [{"Key": args[1] + "data.gz", "ETag": '"test"',
                                      "Size": len(content), "LastModified": start.isoformat()}]}
            Path(args[-1]).write_bytes(content)
            return {"ServerSideEncryption": "AES256"}

    result = compare_s3({"prefix": PREFIX}, Bucket(), tmp_path, Counter(map(sha256, lines)), {"direct": start})
    assert result["direct"]["records"] == 2


def test_late_event_recomputes_gold_without_counting_retransmission():
    expected = make_manifest(make_plan("123456789012", "testing"))["expected"]
    initial = []
    for record in expected:
        _, _, operator, vehicle, _ = record["topic"].split("/")
        payload = record["payload"].copy()
        if payload["propulsion_type"] == "diesel":
            # The archived Lab 04 baseline used 36 km/h for all three diesel samples.
            payload["speed_kmh"] = 36
        initial.append({"payload": payload, "mqtt_topic": record["topic"], "ingestion_time": 1796611487624,
                        "topic_operator_id": operator, "topic_vehicle_id": vehicle})
    base, delta = fixture_records(gzip.compress(b"".join(encode(row) for row in initial)))
    day = date_of(base[0])
    assert len(base) == 8 and len(delta) == 2 and len({date_of(row) for row in base}) == 2
    registry = registries({name: Path(f"data/samples/lab05/{name}.csv").read_bytes() for name in REGISTRY})
    inputs = [item for item in (*base, *delta) if date_of(item) == day]
    contracts = Contracts()
    parsed = [parse_delivery(encode(row), {"source_key": "test", "source_line": line, "batch_id": "demo",
                                           "run_id": "test"}, contracts) for line, row in enumerate(inputs, 1)]
    spark = (SparkSession.builder.master("local[2]").appName("lab10-test").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        classified = classify(spark, parsed, registry).persist()
        assert {row.disposition: row["count"] for row in classified.groupBy("disposition").count().collect()} == {
            "silver": 7, "duplicate": 2,
        }
        (classified.filter("disposition = 'silver'").select(*SILVER_FIELDS).withColumn("event_date", F.lit(day))
         .createOrReplaceTempView("gold_silver_telemetry"))
        intervals = spark.sql(Path("sql/analytics/lab09/intervals.sql").read_text())
        diesel = fact(intervals, False).filter("vehicle_id = 'diesel-bus-001'").first()
        assert (diesel.sample_count, float(diesel.avg_speed_kmh), float(diesel.observed_distance_km)) == (4, 31.5, 0.2)
    finally:
        spark.stop()
