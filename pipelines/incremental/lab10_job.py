"""Recompute affected Silver and Gold partitions in one Glue attempt."""

from hashlib import sha256
from importlib.resources import files
import json
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext
from pyspark.sql import DataFrame, SparkSession, functions as F

from mobility_simulator.contracts import Contracts
from pipelines.gold.metrics import FACTS, SCHEMAS, fact
from pipelines.incremental.state import ATTEMPT, MAX_RECORDS, Json
from pipelines.incremental.storage import Storage
from pipelines.silver.contract import QUARANTINE_FIELDS, SILVER_FIELDS, parse_delivery, registries
from pipelines.silver.transform import classify


def load_records(storage: Storage, work: Json) -> tuple[list[Json], dict[str, set[str]]]:
    contracts = Contracts(files("silver_schemas"))
    deliveries: list[Json] = []
    dates: dict[str, str] = {}
    ids: dict[str, set[str]] = {day: set() for day in work["days"]}
    for day, objects in work["days"].items():
        for entry in objects:
            raw = storage.verified(entry)
            if not raw.endswith(b"\n"):
                raise ValueError("Input NDJSON requires a final LF")
            lines = raw[:-1].split(b"\n")
            if len(deliveries) + len(lines) > MAX_RECORDS:
                raise ValueError("Experiment exceeds the per-job record limit")
            for number, line in enumerate(lines, start=1):
                record = parse_delivery(line, {
                    "source_key": entry["key"], "source_line": number, "run_id": work["attempt"],
                    "batch_id": work["digest"],
                }, contracts)
                if record.get("error_code") is None:
                    event_id = record["event_id"]
                    if record["event_time"].date().isoformat() != day or dates.setdefault(event_id, day) != day:
                        raise ValueError("Event time or identity disagrees with the manifest's UTC date")
                    ids[day].add(event_id)
                deliveries.append(record)
    return deliveries, ids


def write_frame(frame: DataFrame, url: str, columns: tuple[str, ...]) -> None:
    (
        frame.select(*columns, "event_date").coalesce(1).write.mode("errorifexists")
        .option("compression", "snappy").partitionBy("event_date").parquet(url)
    )


def publish_products(
    spark: SparkSession, storage: Storage, bucket: str, base: str, data: DataFrame, days: dict[str, Json],
) -> None:
    silver = data.filter("disposition = 'silver'").select(*SILVER_FIELDS, "event_date")
    expected = {day: report["silver"] for day, report in days.items() if report["silver"]}
    if not expected:
        return
    silver_url = f"s3://{bucket}/{base}silver/"
    write_frame(silver, silver_url, tuple(SILVER_FIELDS))
    check = spark.read.parquet(silver_url).withColumn("event_date", F.col("event_date").cast("string"))
    check = check.select(*silver.columns)
    if {row.event_date: row["count"] for row in check.groupBy("event_date").count().collect()} != expected:
        raise ValueError("Silver row coverage differs from the reconciliation")
    if check.exceptAll(silver).take(1):
        raise ValueError("Silver round trip differs from the staged DataFrame")
    silver.createOrReplaceTempView("gold_silver_telemetry")
    sql = files("gold_sql").joinpath("intervals.sql").read_text(encoding="utf-8")
    intervals = spark.sql(sql)
    for product, by_route in zip(FACTS, (False, True), strict=True):
        url = f"s3://{bucket}/{base}{product}/"
        write_frame(fact(intervals, by_route), url, tuple(SCHEMAS[product]))
        reread = spark.read.parquet(url)
        totals = reread.groupBy("event_date").agg(F.sum("sample_count").alias("samples")).collect()
        if {str(row.event_date): row.samples for row in totals} != expected:
            raise ValueError(f"{product} did not reconcile to Silver")
        if not by_route:
            fields = ("vehicle_id", "sample_count", "avg_speed_kmh", "observed_distance_km")
            for row in reread.select("event_date", *fields).collect():
                metrics = {key: str(row[key]) if row[key] is not None else None for key in fields[2:]}
                days[str(row.event_date)].setdefault("fleet", {})[row.vehicle_id] = {
                    **metrics, "sample_count": row.sample_count,
                }
    for day in expected:
        for product in ("silver", *FACTS):
            written = storage.parquet(f"{base}{product}/event_date={day}/")
            if len(written) != 1:
                raise ValueError("Expected one Parquet file per product and UTC date")
            days[day]["outputs"][product] = written[0]


def main() -> None:
    opts = getResolvedOptions(sys.argv, ["bucket", "account", "prefix", "attempt"])
    attempt = opts["attempt"]
    if not ATTEMPT.fullmatch(attempt):
        raise ValueError("Invalid attempt ID")
    prefix = opts["prefix"]
    base = f"{prefix}attempts/{attempt}/"
    storage = Storage(opts["bucket"], opts["account"])
    content, _ = storage.read(base + "work.json")
    work = json.loads(content)
    if work["attempt"] != attempt:
        raise ValueError("Invalid work identity")
    registry_manifest, _ = storage.json(prefix + "registry.json")
    registry = registries({name: storage.verified(entry) for name, entry in registry_manifest.items()})
    deliveries, ids = load_records(storage, work)
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    classified = classify(spark, deliveries, registry).withColumn(
        "event_date", F.regexp_extract("source_key", r"/event_date=(\d{4}-\d{2}-\d{2})/", 1),
    ).persist()
    try:
        days = {day: {"input": 0, "silver": 0, "duplicate": 0, "quarantine": 0,
                      "event_ids": sorted(ids[day]), "outputs": {}} for day in work["days"]}
        for row in classified.groupBy("event_date", "disposition").count().collect():
            metrics = days[row.event_date]
            metrics[row.disposition] = row["count"]
            metrics["input"] += row["count"]
        if sum(item["input"] for item in days.values()) != len(deliveries):
            raise ValueError("Staged rows differ from the input delivery count")
        rejected = classified.filter("disposition = 'quarantine'").select(*QUARANTINE_FIELDS).collect()
        if rejected:
            storage.write(base + "quarantine.ndjson", "".join(json.dumps(row.asDict()) + "\n" for row in rejected).encode(),
                          kind="application/x-ndjson")
        publish_products(spark, storage, opts["bucket"], base, classified, days)
        storage.write_json(base + "report.json", {"attempt": attempt, "work_sha256": sha256(content).hexdigest(), "days": days})
        print(json.dumps({"event": "incremental_staged", "attempt": attempt, "dates": sorted(days)}))
    finally:
        classified.unpersist()


if __name__ == "__main__":
    main()
