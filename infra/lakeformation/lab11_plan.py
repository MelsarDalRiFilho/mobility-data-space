"""Build the versioned Lab 11 data and permission plan."""

from dataclasses import dataclass
from pathlib import Path
import re

from infra.athena.query_plan import ENGINE
from pipelines.bronze.bronze_data import Json, read_json
from pipelines.bronze.lab05 import REGION

SCAN_LIMIT = 100 * 1024**2
FLEET = "fleet_daily_kpi"
ROUTE = "route_daily_kpi"
FLEET_COLUMNS = (
    "event_date", "operator_id", "vehicle_id", "sample_count", "average_speed_kmh",
    "distance_km", "fuel_l", "energy_kwh",
)
ROUTE_COLUMNS = ("event_date", "route_id", "sample_count", "distance_km")
POLICY_NAME = "mobility-lab11"
TAGS = {"project": "mobility-data-space", "lab": "11"}
NORTH = "operator-01"
SOUTH = "operator-02"


@dataclass(frozen=True)
class Consumer:
    table: str
    columns: tuple[str, ...]
    operator: str | None = None


CONSUMERS = {
    "north": Consumer(FLEET, FLEET_COLUMNS, NORTH),
    "south": Consumer(FLEET, FLEET_COLUMNS, SOUTH),
    "manufacturer": Consumer(FLEET, ("vehicle_id", "distance_km", "fuel_l"), NORTH),
    "maintenance": Consumer(FLEET, ("vehicle_id", "sample_count", "distance_km"), NORTH),
    "energy": Consumer(FLEET, ("event_date", "energy_kwh"), SOUTH),
    "municipality": Consumer(ROUTE, ROUTE_COLUMNS),
    "research": Consumer(ROUTE, ROUTE_COLUMNS),
}

# The north bus baseline and correction use the Lab 10 reconciliation values.
BASE = (
    ("2026-01-01", NORTH, "diesel-a", 4, 36.0, "0.2000", "0.0840", None),
    ("2026-01-01", SOUTH, "electric-b", 2, 30.0, "0.1322", None, "0.1785"),
)
DELTA = (
    ("2026-01-01", NORTH, "diesel-a", 5, 31.5, "0.2000", "0.0840", None),
    ("2026-01-02", SOUTH, "electric-b", 1, 28.0, None, None, None),
)


def resource_plan(account: str, bucket: str, run_id: str) -> Json:
    if not re.fullmatch(r"[a-z][a-z0-9]{2,19}", run_id):
        raise ValueError("Run ID must contain 3 to 20 lowercase letters or digits and start with a letter")
    if not re.fullmatch(r"[0-9]{12}", account) or not re.fullmatch(r"mobility-data-space-lab-us-east-2-[a-f0-9]{8}", bucket):
        raise ValueError("Lab 10 evidence does not identify a valid Ohio lab bucket and account")
    return {
        "schema_version": "1.0.0", "lab": "11", "run_id": run_id, "account": account,
        "bucket": bucket, "region": REGION, "database": f"mobility_lab11_{run_id}",
        "prefix": f"lab-tests/11/{run_id}/", "name": f"mobility-lab11-{run_id}",
    }


def build_plan(source: Path, run_id: str) -> Json:
    if not re.fullmatch(r"[a-z][a-z0-9]{2,19}", run_id):
        raise ValueError("Run ID must contain 3 to 20 lowercase letters or digits and start with a letter")
    evidence = read_json(source / "plan.json")
    for name in ("orchestration-summary.json", "streaming-summary.json", "final-checkpoint.json"):
        if not read_json(source / name):
            raise ValueError(f"Missing completed Lab 10 evidence: {name}")
    return resource_plan(evidence["account"], evidence["bucket"], run_id)


def workgroup(plan: Json, participant: str) -> Json:
    result_prefix = f"{plan['prefix']}results/{participant}/"
    return {
        "Name": f"{plan['name']}-{participant}",
        "Description": f"Mobility Data Space Lab 11 ({plan['run_id']}, {participant})",
        "Configuration": {
            "EnforceWorkGroupConfiguration": True, "BytesScannedCutoffPerQuery": SCAN_LIMIT,
            "EngineVersion": {"SelectedEngineVersion": ENGINE},
            "ResultConfiguration": {
                "OutputLocation": f"s3://{plan['bucket']}/{result_prefix}",
                "ExpectedBucketOwner": plan["account"],
                "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"},
            },
        },
    }


def data_location(plan: Json, table: str) -> str:
    return f"s3://{plan['bucket']}/{plan['prefix']}data/{table}/"


def filter_definition(plan: Json, name: str, consumer: Consumer) -> Json:
    row_filter: Json = {"AllRowsWildcard": {}}
    if consumer.operator:
        row_filter = {"FilterExpression": f"operator_id = '{consumer.operator}'"}
    return {
        "TableCatalogId": plan["account"], "DatabaseName": plan["database"],
        "TableName": consumer.table, "Name": f"share_{name}",
        "RowFilter": row_filter, "ColumnNames": list(consumer.columns),
    }


def policy(*statements: Json) -> Json:
    return {"Version": "2012-10-17", "Statement": list(statements)}


def allow(actions: list[str], resources: list[str], **constraints: Json) -> Json:
    return {"Effect": "Allow", "Action": actions, "Resource": resources, **constraints}


def s3_access(plan: Json, prefix: str, actions: list[str]) -> tuple[Json, ...]:
    bucket = f"arn:aws:s3:::{plan['bucket']}"
    return (
        allow(["s3:GetBucketLocation"], [bucket]),
        allow(["s3:ListBucket"], [bucket], Condition={"StringLike": {"s3:prefix": [prefix, f"{prefix}*"]}}),
        allow(actions, [f"{bucket}/{prefix}*"]),
    )


def consumer_policy(plan: Json, name: str) -> Json:
    account = plan["account"]
    glue = f"arn:aws:glue:{REGION}:{account}"
    db = plan["database"]
    group = workgroup(plan, name)["Name"]
    return policy(
        allow(["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults",
               "athena:GetWorkGroup"], [f"arn:aws:athena:{REGION}:{account}:workgroup/{group}"]),
        allow(["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"],
              [f"{glue}:catalog", f"{glue}:database/{db}", f"{glue}:table/{db}/*"]),
        allow(["lakeformation:GetDataAccess"], ["*"]),
        *s3_access(plan, f"{plan['prefix']}results/{name}/", [
            "s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload",
        ]),
    )


def fleet_values(rows: tuple[tuple, ...]) -> str:
    def values(row: tuple) -> str:
        day, operator, vehicle, count, speed, *totals = row
        decimals = ", ".join(f"DECIMAL '{value}'" if value is not None else "CAST(NULL AS DECIMAL(14,4))"
                             for value in totals)
        return f"(DATE '{day}', '{operator}', '{vehicle}', {count}, DOUBLE '{speed}', {decimals})"

    return ",\n".join(map(values, rows))


def fleet_proof(consumer: Consumer) -> list[list[str | None]]:
    rows = sorted((BASE[1], *DELTA), key=lambda row: row[:3])
    return [
        [None if row[index] is None else str(row[index]) for index in
         (FLEET_COLUMNS.index(column) for column in consumer.columns)]
        for row in rows if row[1] == consumer.operator
    ]


ROUTE_PROOF = [["2026-01-01", "route-a", "7", "0.3322"], ["2026-01-02", "route-b", "1", None]]
