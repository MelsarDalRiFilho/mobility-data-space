"""Generate Parquet Gold products from the exact verified Silver input objects."""

from importlib.resources import files
import json
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext
from pyspark.sql import functions as F

from pipelines.gold.metrics import products, write_products


def main() -> None:
    options = getResolvedOptions(sys.argv, ["source_files", "source_partitions", "source_run", "locations"])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    inputs = json.loads(options["source_files"])
    # Exact files bypass directory discovery. Recover the partition from UTC event time.
    silver = spark.read.parquet(*inputs).withColumn("event_date", F.to_date("event_time").cast("string")).persist()
    try:
        expected = json.loads(options["source_partitions"])
        actual = {row.event_date: row["count"] for row in silver.groupBy("event_date").count().collect()}
        counts = silver.agg(F.countDistinct("event_id"), F.collect_set("run_id"), F.count("run_id")).first()
        total = sum(expected.values())
        if actual != expected or tuple(counts) != (total, [options["source_run"]], total):
            raise ValueError("Silver rows differ from the verified source run or contain duplicate events")
        sql = files("gold_sql").joinpath("intervals.sql").read_text(encoding="utf-8")
        tables = products(silver, sql)
        write_products(tables, json.loads(options["locations"]))
        print(json.dumps({"event": "gold_written", "input": total, "products": sorted(tables)}), flush=True)
    finally:
        silver.unpersist()


if __name__ == "__main__":
    main()
