"""Build Lab 06 catalog definitions from a verified Bronze manifest."""

from copy import deepcopy
from datetime import date
import json
import re

from pipelines.bronze.bronze_data import Json, REGISTRY, validate_manifest
from pipelines.bronze.lab05 import REGION

TELEMETRY_PREFIX = "bronze/telemetry/"
JSON_SERDE = "org.apache.hive.hcatalog.data.JsonSerDe"
CSV_SERDE = "org.apache.hadoop.hive.serde2.OpenCSVSerde"
PAYLOAD_COLUMNS = {
    "event_id": "string",
    "schema_version": "string",
    "event_time": "string",
    "operator_id": "string",
    "vehicle_id": "string",
    "vehicle_type": "string",
    "propulsion_type": "string",
    "route_id": "string",
    "trip_id": "string",
    "latitude_deg": "double",
    "longitude_deg": "double",
    "speed_kmh": "double",
    "odometer_km": "double",
    "operating_hours": "double",
    "engine_temperature_c": "double",
    "fuel_consumed_l": "double",
    "energy_consumed_kwh": "double",
    "passenger_count": "bigint",
    "door_state": "string",
}
PAYLOAD_TYPE = "struct<" + ",".join(f"{name}:{kind}" for name, kind in PAYLOAD_COLUMNS.items()) + ">"


def columns(fields: dict[str, str]) -> list[Json]:
    return [{"Name": name, "Type": kind} for name, kind in fields.items()]


def table_input(dataset: str, bucket: str) -> Json:
    if dataset == "telemetry":
        prefix = TELEMETRY_PREFIX
        domain = "fleet_operations"
        fields = {
            "mqtt_topic": "string", "topic_operator_id": "string", "topic_vehicle_id": "string",
            "ingestion_time": "bigint", "payload": PAYLOAD_TYPE,
        }
        partitions = ("arrival_date", "hour")
        parameters = {"classification": "json", "compressionType": "gzip"}
        serde = {"SerializationLibrary": JSON_SERDE}
    else:
        prefix = f"bronze/registry/{dataset}/"
        domain = "fleet_reference"
        fields = {name: ("int" if name == "capacity" else "string") for name in REGISTRY[dataset]}
        partitions = ("ingestion_date", "batch_id")
        parameters = {"classification": "csv", "skip.header.line.count": "1"}
        serde = {"SerializationLibrary": CSV_SERDE, "Parameters": {"separatorChar": ","}}
    return {
        "Name": dataset,
        "Description": f"Mobility Data Space Bronze {dataset} contract v1",
        "TableType": "EXTERNAL_TABLE",
        "PartitionKeys": columns(dict.fromkeys(partitions, "string")),
        "Parameters": {**parameters, "mobility_schema_version": "1.0.0", "mobility_domain": domain,
                       "mobility_source": prefix, "EXTERNAL": "TRUE"},
        "StorageDescriptor": {
            "Columns": columns(fields),
            "Location": f"s3://{bucket}/{prefix}",
            "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            "Compressed": dataset == "telemetry",
            "SerdeInfo": serde,
        },
    }


def storage_partitions(table: Json, entries: list[Json], bucket: str) -> list[Json]:
    root = table["StorageDescriptor"]["Location"]
    names = [key["Name"] for key in table["PartitionKeys"]]
    partitions: dict[tuple[str, ...], Json] = {}
    for entry in entries:
        location = f"s3://{bucket}/{entry['key'].rsplit('/', 1)[0]}/"
        segments = location.removeprefix(root).strip("/").split("/")
        pairs = [segment.split("=", 1) for segment in segments]
        if [pair[0] for pair in pairs] != names:
            raise ValueError(f"Unexpected partition path for {table['Name']}")
        values = tuple(pair[1] for pair in pairs)
        date.fromisoformat(values[0])
        descriptor = deepcopy(table["StorageDescriptor"])
        descriptor["Location"] = location
        partitions[values] = {"Values": list(values), "StorageDescriptor": descriptor}
    return [partitions[values] for values in sorted(partitions)]


def build_plan(manifest: Json, inventory: Json, run_id: str) -> Json:
    validate_manifest(manifest)
    account = inventory["account"]
    bucket = manifest["bucket"]
    if (
        not re.fullmatch(r"[a-z0-9]{6,20}", run_id) or not re.fullmatch(r"[0-9]{12}", account)
        or inventory["bucket"] != bucket or inventory["region"] != REGION
    ):
        raise ValueError("Invalid run ID or Lab 04 account, region or bucket inventory")
    discovery = f"mobility_bronze_discovery_{run_id}"
    declared = f"mobility_bronze_contract_{run_id}"
    name = f"mobility-lab06-{run_id}"
    role = f"AWSGlueServiceRole-{name}"
    role_arn = f"arn:aws:iam::{account}:role/{role}"
    glue = f"arn:aws:glue:{REGION}:{account}"
    crawler_arn = f"{glue}:crawler/{name}"
    logs = f"arn:aws:logs:{REGION}:{account}:log-group:/aws-glue/crawlers"
    tags = {"project": "mobility-data-space", "environment": "lab", "lab": "06", "run-id": run_id}
    targets = {"S3Targets": [{"Path": f"s3://{bucket}/{TELEMETRY_PREFIX.rstrip('/')}"}]}
    config = {
        "Version": 1.0, "Grouping": {"TableGroupingPolicy": "CombineCompatibleSchemas"},
        "CrawlerOutput": {"Tables": {"TableThreshold": 1}}, "CreatePartitionIndex": False,
    }
    tables = {dataset: table_input(dataset, bucket) for dataset in ("telemetry", *REGISTRY)}
    partitions = {
        dataset: storage_partitions(table, [row for row in manifest["objects"] if row["dataset"] == dataset], bucket)
        for dataset, table in tables.items()
    }
    trust = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Action": "sts:AssumeRole", "Principal": {"Service": "glue.amazonaws.com"},
        "Condition": {"StringEqualsIfExists": {"aws:SourceAccount": account},
                      "ArnEqualsIfExists": {"aws:SourceArn": crawler_arn}},
    }]}
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": f"arn:aws:s3:::{bucket}"},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}",
         "Condition": {"StringLike": {"s3:prefix": [TELEMETRY_PREFIX.rstrip("/"), f"{TELEMETRY_PREFIX}*"]}}},
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{bucket}/{TELEMETRY_PREFIX}*"},
        {"Effect": "Allow", "Action": [
            "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:GetPartition",
            "glue:GetPartitions", "glue:BatchGetPartition", "glue:CreatePartition", "glue:BatchCreatePartition",
        ], "Resource": [f"{glue}:catalog", f"{glue}:database/{discovery}", f"{glue}:table/{discovery}/*"]},
        {"Effect": "Allow", "Action": "logs:CreateLogGroup", "Resource": [logs, f"{logs}:*"]},
        {"Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": f"{logs}:log-stream:{name}*"},
    ]}
    crawler = {
        "Name": name, "Role": role_arn, "DatabaseName": discovery, "Targets": targets, "Tags": tags,
        "SchemaChangePolicy": {"UpdateBehavior": "LOG", "DeleteBehavior": "LOG"},
        "Configuration": json.dumps(config),
    }
    return {
        "account": account, "bucket": bucket, "run_id": run_id, "batch_id": manifest["batch_id"],
        "discovery": discovery, "declared": declared, "role": role, "role_arn": role_arn, "tags": tags,
        "trust": trust, "policy": policy, "crawler": crawler, "tables": tables, "partitions": partitions,
    }


def field_types(table: Json) -> dict[str, str]:
    fields = {}
    for column in table["StorageDescriptor"]["Columns"]:
        name = column["Name"]
        kind = re.sub(r"\s+", "", column["Type"].lower()).replace("`", "")
        if name == "payload" and re.fullmatch(r"struct<[a-z_0-9]+:[a-z_0-9]+(?:,[a-z_0-9]+:[a-z_0-9]+)*>", kind):
            for member in kind[7:-1].split(","):
                child, child_type = member.split(":")
                fields[f"payload.{child}"] = child_type
        else:
            fields[name] = kind
    return fields


def compare_schema(declared: Json, inferred: Json) -> Json:
    expected = field_types(declared)
    actual = field_types(inferred)
    return {
        "missing_in_inferred": sorted(expected.keys() - actual.keys()),
        "extra_in_inferred": sorted(actual.keys() - expected.keys()),
        "type_differences": {
            name: {"declared": expected[name], "inferred": actual[name]}
            for name in sorted(expected.keys() & actual.keys()) if expected[name] != actual[name]
        },
    }
