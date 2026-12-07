"""Verify Gold interval eligibility, aggregation and Parquet contracts."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pipelines.gold.metrics import SCHEMAS, products, write_products

SQL = Path("sql/analytics/lab09/intervals.sql").read_text()
TELEMETRY = """
    event_id string, operator_id string, operator_name string, vehicle_id string, vehicle_type string,
    propulsion_type string, vehicle_capacity int, route_id string, route_name string, trip_id string,
    event_time timestamp, event_date string, speed_kmh double, passenger_count bigint,
    odometer_km double, operating_hours double, fuel_consumed_l double, energy_consumed_kwh double
"""


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("lab09-test")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def reading(
    event: str, seconds: int, distance: float, energy: float | None,
    *, speed: float = 20.0, passengers: int | None = 10, route: str | None = "route-a",
    trip: str | None = "trip-a",
) -> tuple:
    instant = datetime(2026, 12, 6, 12, tzinfo=timezone.utc) + timedelta(seconds=seconds)
    return (
        event, "operator-a", "North", "bus-a", "bus", "electric", 20, route, route, trip,
        instant, instant.date().isoformat(), speed, passengers, distance, 0.0, None, energy,
    )


def test_gold_preserves_coverage_and_allocates_only_same_trip_intervals(spark, tmp_path: Path):
    rows = [
        reading("g", 80, 1.1, None, passengers=None),
        reading("d", 30, 1.4, 0.8, route="route-b", trip="trip-b"),
        reading("a", 0, 1.0, 0.0),
        reading("b", 10, 1.2, 0.3, passengers=20),
        reading("c", 20, 1.3, 0.6, route="route-b", trip="trip-b"),
        reading("e", 40, 0.0, 0.1, route="route-b", trip="trip-b"),
        reading("f", 70, 1.0, None, passengers=None),
        reading("h", 90, 1.2, None, passengers=None, route=None, trip=None),
        reading("i", 90, 1.2, None, passengers=None, route=None, trip=None),
        reading("j", 100, 1.3, 1.0, route=None, trip=None),
    ]
    gold = products(spark.createDataFrame(rows, TELEMETRY), SQL)
    locations = {name: str(tmp_path / name) for name in SCHEMAS}
    write_products(gold, locations)
    fleet, = spark.read.parquet(locations["fleet_daily_kpi"]).collect()
    assert (fleet.sample_count, fleet.distance_intervals, fleet.energy_intervals) == (10, 5, 3)
    assert fleet.observed_distance_km == Decimal("1.500000")
    assert fleet.observed_energy_kwh == Decimal("0.800000")
    assert fleet.efficiency_distance_km == Decimal("0.400000")
    assert fleet.electric_kwh_per_km == Decimal("2.000000")
    assert fleet.observed_fuel_l is None and fleet.fuel_intervals == 0
    assert fleet.occupancy_sample_count == 6
    routes = {row.route_id: row for row in spark.read.parquet(locations["route_activity_daily"]).collect()}
    assert {key: row.sample_count for key, row in routes.items()} == {"route-a": 4, "route-b": 3, None: 3}
    assert routes["route-a"].observed_distance_km == Decimal("0.300000")
    assert routes["route-b"].observed_distance_km == Decimal("0.100000")
    assert routes[None].observed_distance_km is None
    assert spark.read.parquet(locations["dim_route"]).count() == 2
    assert len(list(tmp_path.glob("fleet_daily_kpi/event_date=2026-12-06/*.parquet"))) == 1


def test_no_interval_across_gap_or_midnight(spark):
    rows = [reading("a", 0, 1.0, 0.0), reading("b", 40, 1.5, 0.4),
            reading("c", 43199, 5.0, 2.0), reading("d", 43201, 5.1, 2.1)]
    gold = products(spark.createDataFrame(rows, TELEMETRY), SQL)
    assert all(row.observed_distance_km is None and row.distance_intervals == 0
               for row in gold["fleet_daily_kpi"].collect())


def test_conflicting_dimension_attribute_fails(spark):
    first = reading("first", 0, 0.0, 0.0)
    second = reading("second", 10, 0.1, 0.1)
    changed = (*second[:6], 25, *second[7:])
    with pytest.raises(ValueError, match="Inconsistent Silver attributes"):
        products(spark.createDataFrame([first, changed], TELEMETRY), SQL)
