"""Plan deterministic Athena queries and expected results from the Bronze evidence."""

from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
import gzip
import io
import json
from pathlib import Path
import re
from string import Template

from infra.glue.catalog_plan import build_plan as glue_plan
from pipelines.bronze.bronze_data import MAX_BYTES, Json, rows, sha256, verify_bytes

ENGINE = "Athena engine version 3"
SCAN_LIMIT = 10 * 1024**2
SQL = Path(__file__).resolve().parents[2] / "sql/analytics/lab07"


def decimal_result(value: Decimal) -> str:
    return str(value.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP))


def source_results(manifest: Json, batch_dir: Path, telemetry_dir: Path) -> Json:
    raw_objects = {}
    for path in telemetry_dir.glob("bronze-*.ndjson.gz"):
        if path.stat().st_size <= MAX_BYTES:
            body = path.read_bytes()
            raw_objects[sha256(body)] = body
    events = []
    registry = {}
    for entry in manifest["objects"]:
        dataset = entry["dataset"]
        if dataset == "telemetry":
            body = raw_objects.get(entry["sha256"])
            if body is None:
                raise ValueError("Missing telemetry evidence matching the manifest SHA-256")
            verify_bytes(entry, body)
            with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
                content = stream.read(MAX_BYTES + 1)
            if len(content) > MAX_BYTES or not content.endswith(b"\n"):
                raise ValueError("Invalid telemetry evidence length or line terminator")
            events.extend(json.loads(line, parse_float=Decimal) for line in content.splitlines())
        elif dataset != "gtfs":
            path = batch_dir / entry["source"]
            if path.stat().st_size != entry["size_bytes"]:
                raise ValueError(f"Unexpected source file size for {dataset}")
            body = path.read_bytes()
            verify_bytes(entry, body)
            registry[dataset] = rows(body)

    operators = {row["operator_id"]: row["name"] for row in registry["operators"]}
    vehicles = {(row["operator_id"], row["vehicle_id"]) for row in registry["vehicles"]}
    routes = {(row["operator_id"], row["route_id"]) for row in registry["routes"]}
    first = {}
    for envelope in sorted(events, key=lambda record: record["ingestion_time"]):
        event = envelope["payload"]
        previous = first.setdefault(event["event_id"], envelope)
        if previous["ingestion_time"] == envelope["ingestion_time"] and previous["payload"] != event:
            raise ValueError("Conflicting telemetry deliveries share an event ID and ingestion time")
    by_route: dict[tuple[str, str], list[Decimal]] = defaultdict(list)
    for envelope in first.values():
        event = envelope["payload"]
        operator, route = event["operator_id"], event["route_id"]
        if (operator, route) in routes and (operator, event["vehicle_id"]) in vehicles and operator in operators:
            by_route[operator, route].append(Decimal(event["speed_kmh"]))
    summary = [
        str(len(events)), str(len(first)), str(len(events) - len(first)),
        decimal_result(sum(Decimal(record["payload"]["speed_kmh"]) for record in events)),
    ]
    activity = [
        [operator, operators[operator], route, str(len(speeds)), decimal_result(sum(speeds) / len(speeds))]
        for (operator, route), speeds in sorted(by_route.items())
    ]
    return {"summary": [summary], "activity": activity}


def load_sql(name: str, **parameters: str) -> str:
    return Template((SQL / name).read_text()).substitute(parameters).strip()


def build_plan(
    inventory: Json, manifest: Json, catalog: Json, batch_dir: Path, telemetry_dir: Path, run_id: str,
) -> Json:
    if not re.fullmatch(r"[a-z0-9]{6,20}", run_id):
        raise ValueError("Invalid Lab 07 run ID")
    reference = glue_plan(manifest, inventory, catalog["run_id"])
    for key in ("account", "bucket", "batch_id", "declared", "tables", "partitions"):
        if catalog[key] != reference[key]:
            raise ValueError("Lab 06 catalog inventory differs from the Bronze contract")
    expected = source_results(manifest, batch_dir, telemetry_dir)
    account, bucket = reference["account"], reference["bucket"]
    database = f"mobility_athena_{run_id}"
    bronze_database = reference["declared"]
    group = f"mobility-lab07-{run_id}"
    output = f"s3://{bucket}/athena-results/lab07/{run_id}/"
    table = reference["tables"]["telemetry"]
    partition_names = [column["Name"] for column in table["PartitionKeys"]]
    descriptor = table["StorageDescriptor"]
    partitions = reference["partitions"]["telemetry"]
    partitions_sql = []
    filters = []
    for partition in partitions:
        values = partition["Values"]
        path = partition["StorageDescriptor"]["Location"]
        pairs = ", ".join(f"{column}='{value}'" for column, value in zip(partition_names, values))
        partitions_sql.append(f"PARTITION ({pairs}) LOCATION '{path}'")
        filters.append("(" + " AND ".join(
            f"t.{column} = '{value}'" for column, value in zip(partition_names, values)
        ) + ")")
    telemetry_filter = " OR ".join(filters)
    excluded_day = next(f"1900-01-{day:02}" for day in range(1, 32)
                        if all(item["Values"][0] != f"1900-01-{day:02}" for item in partitions))
    registry_filter = f"ingestion_date = '{manifest['ingestion_date']}' AND batch_id = '{manifest['batch_id']}'"
    ddl_columns = ",\n    ".join(f"{col['Name']} {col['Type']}" for col in descriptor["Columns"])
    ddl_keys = ", ".join(f"{col['Name']} string" for col in table["PartitionKeys"])
    json_table = f"{database}.telemetry_json"
    parquet_table = f"{database}.telemetry_parquet"
    projection = (
        f"SELECT payload.event_id AS event_id, payload.speed_kmh AS speed_kmh FROM {json_table} AS t "
        f"WHERE {telemetry_filter}"
    )
    queries = [
        {"name": "create_external", "sql": (
            f"CREATE EXTERNAL TABLE {json_table} (\n    {ddl_columns}\n)\n"
            f"PARTITIONED BY ({ddl_keys})\n"
            f"ROW FORMAT SERDE '{descriptor['SerdeInfo']['SerializationLibrary']}'\n"
            f"STORED AS TEXTFILE\nLOCATION '{descriptor['Location']}'\n"
            "TBLPROPERTIES ('classification'='json')"
        )},
        {"name": "register_partitions", "sql": f"ALTER TABLE {json_table} ADD " + "\n".join(partitions_sql)},
        {"name": "json_summary", "sql": load_sql("telemetry_summary.sql", projection=projection),
         "expected": expected["summary"]},
        {"name": "route_activity", "sql": load_sql(
            "route_activity.sql", bronze_database=bronze_database,
            telemetry_filter=telemetry_filter, registry_filter=registry_filter,
        ), "expected": expected["activity"]},
        {"name": "explain_partition", "sql": (
            f"EXPLAIN SELECT arrival_date, hour, payload.event_id FROM {json_table} AS t WHERE {telemetry_filter}"
        )},
        {"name": "pruned_empty", "sql": (
            f"SELECT COUNT(*) FROM {json_table} WHERE arrival_date = '{excluded_day}'"
        ), "expected": [["0"]]},
        {"name": "create_parquet", "sql": (
            f"CREATE TABLE {parquet_table} WITH (format='PARQUET', write_compression='SNAPPY') AS {projection}"
        )},
        {"name": "parquet_summary", "sql": load_sql(
            "telemetry_summary.sql", projection=f"SELECT event_id, speed_kmh FROM {parquet_table}",
        ), "expected": expected["summary"]},
    ]
    return {
        "account": account, "bucket": bucket, "database": database, "source_database": bronze_database,
        "source_tables": reference["tables"], "source_partitions": reference["partitions"],
        "run_id": run_id, "batch_id": manifest["batch_id"], "group": group, "output": output,
        "group_config": {
            "EnforceWorkGroupConfiguration": True, "BytesScannedCutoffPerQuery": SCAN_LIMIT,
            "EngineVersion": {"SelectedEngineVersion": ENGINE},
            "ResultConfiguration": {
                "OutputLocation": output, "ExpectedBucketOwner": account,
                "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"},
            },
        },
        "partition_values": [partition["Values"] for partition in partitions], "queries": queries,
    }
