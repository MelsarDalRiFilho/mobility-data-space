"""Pin the verified Silver inputs and build the Lake Gold publication plan."""

from datetime import date
import json
from pathlib import Path, PurePosixPath
import re
from string import Template

from infra.athena.query_plan import ENGINE, SCAN_LIMIT
from infra.glue.catalog_plan import columns
from infra.glue.lab06 import require_fields
from infra.glue.silver_plan import archive, partition as silver_partition, table as silver_table
from pipelines.bronze.bronze_data import Json, describe, read_json
from pipelines.bronze.lab05 import REGION
from pipelines.gold.metrics import FACTS, SCHEMAS

ROOT = Path(__file__).resolve().parents[2]
SQL = ROOT / "sql/analytics/lab09"
FILES = ("lab09_job.py", "gold09.zip")
POLICY_NAME = "mobility-lab09-etl"


def package(directory: Path) -> dict[str, Path]:
    paths = {name: directory / name for name in FILES}
    paths[FILES[0]].write_bytes((ROOT / "pipelines/gold" / FILES[0]).read_bytes())
    members = {name + "/__init__.py": b"" for name in ("pipelines", "pipelines/gold", "gold_sql")}
    members["pipelines/gold/metrics.py"] = (ROOT / "pipelines/gold/metrics.py").read_bytes()
    members["gold_sql/intervals.sql"] = (SQL / "intervals.sql").read_bytes()
    archive(paths[FILES[1]], members)
    return paths


def source_snapshot(state: Path) -> tuple[Json, Json, list[Json], Json]:
    source, summary, catalog, inventory, job = [
        read_json(state / name) for name in
        ("plan.json", "summary.json", "catalog.json", "output-inventory.json", "job-run.json")
    ]
    if not re.fullmatch(r"[a-z0-9]{6,20}", source["run_id"]):
        raise ValueError("Invalid Silver run ID")
    run = source["run_id"]
    require_fields(summary, {"run_id": run, "batch_id": source["batch_id"], "manifest_sha256": source["manifest"]["sha256"]},
                   "Silver summary")
    require_fields(job, {"JobRunState": "SUCCEEDED", "JobName": source["job"]["Name"]}, "Silver job")
    if source["silver"] != f"silver/vehicle_telemetry/lab08/{run}/" or source["database"] != f"mobility_silver_{run}":
        raise ValueError("Unexpected Silver location")
    days = summary["partitions"]
    if not days or sum(days.values()) != summary["silver"] or len(days) > 20 or not all(
        date.fromisoformat(day).isoformat() == day and type(count) is int and count > 0 for day, count in days.items()
    ):
        raise ValueError("Invalid Silver partition counts")
    require_fields(catalog["table"], silver_table(source), "Silver evidence table")
    parts = {item["Values"][0]: item for item in catalog["partitions"]}
    if parts.keys() != days.keys():
        raise ValueError("Silver catalog partition dates differ from the reconciled dates")
    objects = {item["Key"]: item for item in inventory["objects"]}
    pinned = []
    for day in sorted(days):
        require_fields(parts[day], silver_partition(source, day), "Silver evidence partition")
        pattern = re.escape(f"{source['silver']}event_date={day}/") + r"part-[a-zA-Z0-9._-]+\.parquet"
        matches = [key for key in inventory["parquet_files"] if re.fullmatch(pattern, key)]
        if len(matches) != 1:
            raise ValueError("Expected one verified Silver Parquet file per date")
        record = objects[matches[0]]
        pinned.append({key: record[key] for key in ("Key", "Size", "ETag")})
    return source, summary, pinned, catalog


def build_plan(source_dir: Path, run_id: str, paths: dict[str, Path]) -> Json:
    source, summary, pinned, catalog = source_snapshot(source_dir)
    account, bucket = source["account"], source["bucket"]
    if (
        not re.fullmatch(r"[a-z0-9]{6,20}", run_id)
        or not re.fullmatch(r"[0-9]{12}", account)
        or not re.fullmatch(r"mobility-data-space-lab-us-east-2-[a-z0-9-]+", bucket)
    ):
        raise ValueError("Invalid Gold run, account or bucket")
    name = f"mobility-lab09-{run_id}"
    role = f"AWSGlueServiceRole-{name}"
    role_arn = f"arn:aws:iam::{account}:role/{role}"
    job_arn = f"arn:aws:glue:{REGION}:{account}:job/{name}"
    bucket_arn = f"arn:aws:s3:::{bucket}"
    script = f"scripts/lab09/{run_id}/"
    outputs = {name: f"gold/{name}/lab09/{run_id}/" for name in SCHEMAS}
    temp = f"errors/lab09/{run_id}/tmp/"
    folders = (*outputs.values(), temp)
    access_prefixes = (f"gold/*/lab09/{run_id}/", temp)
    markers = [item.rstrip("/") + "_$folder$" for item in access_prefixes]
    ancestors = sorted({str(parent) for item in (*folders, source["silver"]) for parent in PurePosixPath(item).parents
                        if parent != PurePosixPath(".")})
    probes = [key for path in ancestors for key in (path, path + "/", path + "_$folder$")]
    logs = f"/aws-glue/lab09/{run_id}"
    log_arns = [f"arn:aws:logs:{REGION}:{account}:log-group:{logs}/{kind}" for kind in ("error", "output")]
    artifacts = {file: describe("artifact", script + file, file, paths[file].read_bytes()) for file in FILES}
    source_keys = [record["Key"] for record in pinned]
    source_dirs = [key.rsplit("/", 1)[0] for key in source_keys]
    read_keys = [
        *source_keys, *source_dirs, *(key + "_$folder$" for key in source_dirs),
        *(record["key"] for record in artifacts.values()), *markers, *probes,
        *(prefix.rstrip("/") for prefix in access_prefixes), *(prefix + "*" for prefix in access_prefixes),
    ]
    write_keys = [*markers, *(prefix + "*" for prefix in access_prefixes)]
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": bucket_arn},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket_arn, "Condition": {
            "StringLike": {"s3:prefix": [
                *source_keys, *source_dirs, *(key + "/" for key in source_dirs),
                *(key + "_$folder$" for key in source_dirs), *markers,
                *(key for prefix in (*access_prefixes, script) for key in (prefix.rstrip("/"), prefix + "*")),
            ]},
        }},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket_arn, "Condition": {
            "StringEqualsIfExists": {"s3:prefix": ["", *probes]},
        }},
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": [f"{bucket_arn}/{key}" for key in read_keys]},
        {"Effect": "Allow", "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
         "Resource": [f"{bucket_arn}/{key}" for key in write_keys]},
        {"Effect": "Allow", "Action": "s3:DeleteObject", "Resource": [
            f"{bucket_arn}/{prefix}{suffix}" for prefix in access_prefixes for suffix in ("_temporary/", "_temporary/*")
        ]},
        {"Effect": "Allow", "Action": "logs:CreateLogGroup", "Resource": log_arns},
        {"Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": [arn + ":log-stream:*" for arn in log_arns]},
    ]}
    if len(json.dumps(policy, separators=(",", ":"))) > 10240:
        raise ValueError("Gold IAM policy exceeds the 10,240-character aggregate inline role limit")
    trust = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Action": "sts:AssumeRole", "Principal": {"Service": "glue.amazonaws.com"},
        "Condition": {"StringEqualsIfExists": {"aws:SourceAccount": account},
                      "ArnEqualsIfExists": {"aws:SourceArn": job_arn}},
    }]}
    parameters = {
        "--source_files": json.dumps([f"s3://{bucket}/{key}" for key in source_keys]),
        "--locations": json.dumps({name: f"s3://{bucket}/{prefix}" for name, prefix in outputs.items()}),
        "--source_partitions": json.dumps(summary["partitions"], sort_keys=True),
        "--source_run": source["run_id"],
        "--extra-py-files": f"s3://{bucket}/{script}{FILES[1]}",
        "--TempDir": f"s3://{bucket}/{temp}",
        "--custom-logGroup-prefix": logs,
        "--job-bookmark-option": "job-bookmark-disable",
        "--enable-s3-parquet-optimized-committer": "true",
        "--job-language": "python",
    }
    tags = {"project": "mobility-data-space", "environment": "lab", "lab": "09", "run-id": run_id}
    job = {"Name": name, "Role": role_arn, "GlueVersion": "5.0", "WorkerType": "G.1X", "NumberOfWorkers": 2,
           "MaxRetries": 0, "Timeout": 5, "ExecutionClass": "STANDARD", "JobRunQueuingEnabled": False,
           "ExecutionProperty": {"MaxConcurrentRuns": 1}, "NonOverridableArguments": parameters, "Tags": tags,
           "Command": {"Name": "glueetl", "ScriptLocation": f"s3://{bucket}/{script}{FILES[0]}"}}
    output = f"s3://{bucket}/athena-results/lab09/{run_id}/"
    database = f"mobility_gold_{run_id}"
    return {
        "lab": "09", "account": account, "bucket": bucket, "run_id": run_id, "batch_id": source["batch_id"],
        "job": job, "role": role, "trust": trust, "policy": policy, "tags": tags, "logs": logs,
        "artifacts": artifacts, "script": script, "outputs": outputs, "temp": temp,
        "inputs": pinned, "days": summary["partitions"], "database": database,
        "source_database": source["database"], "source_tables": {"vehicle_telemetry": silver_table(source)},
        "source_partitions": {"vehicle_telemetry": [silver_partition(source, day) for day in summary["partitions"]]},
        "group": name, "output": output, "group_config": {
            "ResultConfiguration": {"OutputLocation": output, "ExpectedBucketOwner": account,
                                    "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"}},
            "EnforceWorkGroupConfiguration": True, "BytesScannedCutoffPerQuery": SCAN_LIMIT,
            "EngineVersion": {"SelectedEngineVersion": ENGINE},
        },
        "view_sql": Template((SQL / "route_performance.sql").read_text()).substitute(database=database).strip(),
    }


def table(plan: Json, dataset: str) -> Json:
    return {
        "Name": dataset, "TableType": "EXTERNAL_TABLE",
        "PartitionKeys": columns({"event_date": "string"}) if dataset in FACTS else [],
        "Parameters": {"classification": "parquet", "compressionType": "snappy", "EXTERNAL": "TRUE",
                       "mobility_schema_version": "1.0.0", "mobility_lab": "09"},
        "StorageDescriptor": {
            "Columns": columns(SCHEMAS[dataset]), "Location": f"s3://{plan['bucket']}/{plan['outputs'][dataset]}",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
            "Compressed": True,
        },
    }
