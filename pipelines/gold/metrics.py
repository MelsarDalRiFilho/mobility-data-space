"""Aggregate run-scoped Gold telemetry facts and snapshot dimensions."""

from collections.abc import Mapping

from pyspark.sql import Column, DataFrame, functions as F

DIMENSIONS = {
    "dim_operator": (("operator_id",), {"operator_name": "string"}),
    "dim_vehicle": (("operator_id", "vehicle_id"), {
        "vehicle_type": "string", "propulsion_type": "string", "vehicle_capacity": "int",
    }),
    "dim_route": (("operator_id", "route_id"), {"route_name": "string"}),
}
FACTS = ("fleet_daily_kpi", "route_activity_daily")
DECIMAL = "decimal(24,6)"
FACT_FIELDS = {
    "sample_count": "bigint", "speed_sum_kmh": DECIMAL, "occupancy_sample_count": "bigint",
    "occupancy_ratio_sum": DECIMAL, "valid_interval_count": "bigint",
    "distance_intervals": "bigint", "fuel_intervals": "bigint", "energy_intervals": "bigint",
    "observed_distance_km": DECIMAL, "observed_fuel_l": DECIMAL, "observed_energy_kwh": DECIMAL,
    "efficiency_distance_km": DECIMAL, "efficiency_energy_kwh": DECIMAL,
    "avg_speed_kmh": DECIMAL, "avg_occupancy_pct": DECIMAL, "electric_kwh_per_km": DECIMAL,
}
SCHEMAS = {
    **{name: {**dict.fromkeys(keys, "string"), **attributes} for name, (keys, attributes) in DIMENSIONS.items()},
    FACTS[0]: {"operator_id": "string", "vehicle_id": "string", **FACT_FIELDS},
    FACTS[1]: {"operator_id": "string", "vehicle_id": "string", "route_id": "string", **FACT_FIELDS},
}


def snapshot(frame: DataFrame, keys: tuple[str, ...], attributes: Mapping[str, str]) -> DataFrame:
    dimension = frame.dropna(subset=list(keys)).select(*keys, *attributes).distinct()
    if dimension.groupBy(*keys).count().filter("count > 1").take(1):
        raise ValueError(f"Inconsistent Silver attributes for {', '.join(keys)}")
    return dimension


def metric_sum(column: Column, name: str) -> Column:
    return F.sum(column).cast(DECIMAL).alias(name)


def fact(intervals: DataFrame, by_route: bool) -> DataFrame:
    keys = SCHEMAS[FACTS[1 if by_route else 0]].keys() - FACT_FIELDS.keys()
    dimension_keys = [key for key in ("operator_id", "vehicle_id", "route_id") if key in keys]
    eligible = F.col("route_interval_valid" if by_route else "interval_valid")
    distance = F.when(eligible, F.col("distance_km"))
    fuel = F.when(eligible, F.col("fuel_l"))
    energy = F.when(eligible, F.col("energy_kwh"))
    paired = (distance > 0) & energy.isNotNull()
    totals = intervals.groupBy("event_date", *dimension_keys).agg(
        F.count("*").alias("sample_count"),
        metric_sum(F.col("speed_kmh"), "speed_sum_kmh"),
        F.count("occupancy_ratio").alias("occupancy_sample_count"),
        metric_sum(F.col("occupancy_ratio"), "occupancy_ratio_sum"),
        F.count(F.when(eligible, 1)).alias("valid_interval_count"),
        F.count(distance).alias("distance_intervals"),
        F.count(fuel).alias("fuel_intervals"),
        F.count(energy).alias("energy_intervals"),
        metric_sum(distance, "observed_distance_km"),
        metric_sum(fuel, "observed_fuel_l"),
        metric_sum(energy, "observed_energy_kwh"),
        metric_sum(F.when(paired, distance), "efficiency_distance_km"),
        metric_sum(F.when(paired, energy), "efficiency_energy_kwh"),
    )
    return (
        totals.withColumn("avg_speed_kmh", F.expr("try_divide(speed_sum_kmh, sample_count)").cast(DECIMAL))
        .withColumn("avg_occupancy_pct", F.expr("try_divide(100 * occupancy_ratio_sum, occupancy_sample_count)").cast(DECIMAL))
        .withColumn("electric_kwh_per_km", F.expr("try_divide(efficiency_energy_kwh, efficiency_distance_km)").cast(DECIMAL))
    )


def products(silver: DataFrame, intervals_sql: str) -> dict[str, DataFrame]:
    silver.createOrReplaceTempView("gold_silver_telemetry")
    intervals = silver.sparkSession.sql(intervals_sql)
    return {
        **{name: snapshot(silver, keys, attributes) for name, (keys, attributes) in DIMENSIONS.items()},
        FACTS[0]: fact(intervals, by_route=False),
        FACTS[1]: fact(intervals, by_route=True),
    }


def write_products(tables: Mapping[str, DataFrame], locations: Mapping[str, str]) -> None:
    for name, frame in tables.items():
        keys = ["event_date"] if name in FACTS else []
        writer = frame.select(*SCHEMAS[name], *keys).coalesce(1).write.mode("errorifexists")
        if keys:
            writer = writer.partitionBy(*keys)
        writer.option("compression", "snappy").parquet(locations[name])
