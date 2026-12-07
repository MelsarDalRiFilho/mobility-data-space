"""Classify Bronze deliveries and write the run-scoped Silver dataset."""

from collections import Counter
from collections.abc import Callable
import json

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from pipelines.bronze.bronze_data import Json
from pipelines.silver.contract import FIELDS, QUARANTINE_FIELDS, SILVER_FIELDS


def classify(spark: SparkSession, records: list[Json], registry: dict[str, list[Json]]) -> DataFrame:
    schema = {**FIELDS, "raw_record": "string", "payload_key": "string", "error_code": "string"}
    data = spark.createDataFrame(records, ", ".join(f"{key} {kind}" for key, kind in schema.items()))
    valid = data.filter("error_code IS NULL")
    invalid = data.filter("error_code IS NOT NULL").withColumn("disposition", F.lit("quarantine"))

    ids = Window.partitionBy("event_id")
    order = ids.orderBy("ingestion_time", "source_key", "source_line")
    ranked = valid.withColumn("rank", F.row_number().over(order)).withColumn(
        "conflict", F.min("payload_key").over(ids) != F.max("payload_key").over(ids),
    )
    operators = spark.createDataFrame(registry["operators"], "operator_id string, name string")
    vehicles = spark.createDataFrame(registry["vehicles"], """
        operator_id string, vehicle_id string, vehicle_type string, propulsion_type string, capacity int
    """)
    routes = spark.createDataFrame(registry["routes"], "operator_id string, route_id string, name string")
    enriched = (
        ranked.join(F.broadcast(operators.withColumnRenamed("name", "operator_name")), "operator_id", "left")
        .join(F.broadcast(vehicles.selectExpr(
            "operator_id", "vehicle_id", "vehicle_type as registry_vehicle_type",
            "propulsion_type as registry_propulsion_type", "capacity as vehicle_capacity",
        )), ["operator_id", "vehicle_id"], "left")
        .join(F.broadcast(routes.withColumnRenamed("name", "route_name")), ["operator_id", "route_id"], "left")
    )
    return enriched.withColumn(
        "error_code",
        F.when(F.col("conflict"), "CONFLICTING_EVENT_ID")
        .when(F.col("rank") > 1, F.lit(None).cast("string"))
        .when(F.col("operator_name").isNull(), "UNKNOWN_OPERATOR")
        .when(F.col("vehicle_capacity").isNull(), "UNKNOWN_VEHICLE")
        .when(
            (F.col("vehicle_type") != F.col("registry_vehicle_type"))
            | (F.col("propulsion_type") != F.col("registry_propulsion_type")),
            "VEHICLE_MISMATCH",
        )
        .when(F.col("route_id").isNotNull() & F.col("route_name").isNull(), "UNKNOWN_ROUTE")
        .when(F.col("passenger_count") > F.col("vehicle_capacity"), "CAPACITY_EXCEEDED"),
    ).withColumn(
        "disposition", F.when(F.col("error_code").isNotNull(), "quarantine")
        .when(F.col("rank") > 1, "duplicate").otherwise("silver"),
    ).withColumn(
        "ingestion_lag_ms", F.unix_millis("ingestion_time") - F.unix_millis("event_time"),
    ).unionByName(invalid, allowMissingColumns=True)


def publish(
    spark: SparkSession, records: list[Json], registry: dict[str, list[Json]], output: str,
    write_quarantine: Callable[[bytes], None], bridge: Callable[[DataFrame], DataFrame],
) -> Json:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    classified = classify(spark, records, registry).persist()
    try:
        counts = {row.disposition: row["count"] for row in classified.groupBy("disposition").count().collect()}
        if sum(counts.values()) != len(records):
            raise ValueError("Input, Silver, duplicates and quarantine do not reconcile")
        silver = classified.filter("disposition = 'silver'").select(
            *SILVER_FIELDS, F.to_date("event_time").cast("string").alias("event_date"),
        )
        partitions = {row.event_date: row["count"] for row in silver.groupBy("event_date").count().collect()}
        if partitions:
            (
                bridge(silver).coalesce(1).write.mode("errorifexists")
                .option("compression", "snappy").partitionBy("event_date").parquet(output)
            )
            actual = spark.read.option("basePath", output).parquet(output)
            actual = actual.withColumn("event_date", F.col("event_date").cast("string")).select(*silver.columns)
            if actual.count() != counts["silver"] or actual.exceptAll(silver).limit(1).count():
                raise ValueError("Silver Parquet differs from the reconciled DataFrame")
        rejected = classified.filter("disposition = 'quarantine'").select(
            *QUARANTINE_FIELDS,
        ).orderBy("source_key", "source_line").collect()
        if len(rejected) != counts.get("quarantine", 0):
            raise ValueError("Quarantine count differs from the reconciliation")
        if rejected:
            write_quarantine("".join(json.dumps(row.asDict()) + "\n" for row in rejected).encode())
        return {
            "input": len(records), "silver": counts.get("silver", 0), "duplicates": counts.get("duplicate", 0),
            "quarantine": len(rejected), "quarantine_codes": dict(Counter(row.error_code for row in rejected)),
            "partitions": partitions,
        }
    finally:
        classified.unpersist()
