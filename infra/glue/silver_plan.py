"""Build immutable Glue job artifacts, IAM scope and Silver catalog metadata."""

from datetime import date
from pathlib import Path, PurePosixPath
import re
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from infra.glue.catalog_plan import columns
from pipelines.bronze.bronze_data import Json, describe, validate_manifest
from pipelines.bronze.lab05 import REGION, manifest_entry
from pipelines.silver.contract import SILVER_FIELDS

ROOT = Path(__file__).resolve().parents[2]
JOB_SCRIPT = ROOT / "pipelines/silver/lab08_job.py"
ARTIFACT_NAMES = (JOB_SCRIPT.name, "silver08.zip", "dependencies.gluewheels.zip")
MODULES = (
    "infra/glue/catalog_plan.py", "pipelines/bronze/bronze_data.py", "pipelines/bronze/lab05.py",
    "pipelines/silver/contract.py", "pipelines/silver/transform.py",
    "simulator/src/mobility_simulator/contracts.py", "simulator/src/mobility_simulator/__init__.py",
)
PACKAGES = ("infra", "infra/glue", "pipelines", "pipelines/bronze", "pipelines/silver", "silver_schemas")
TAGS = {"project": "mobility-data-space", "environment": "lab", "lab": "08"}
POLICY_NAME = "mobility-lab08-etl"
TIMEOUT = 5


def archive(destination: Path, members: dict[str, bytes]) -> None:
    with ZipFile(destination, "w") as output:
        for name, content in sorted(members.items()):
            output.writestr(ZipInfo(name), content, compress_type=ZIP_DEFLATED)


def artifacts(state: Path, wheels: Path) -> dict[str, Path]:
    dependencies = list(wheels.glob("*.whl"))
    if not dependencies:
        raise ValueError("Download the Glue Python wheels before planning")
    modules = {name.removeprefix("simulator/src/"): (ROOT / name).read_bytes() for name in MODULES}
    modules.update({name + "/__init__.py": b"" for name in PACKAGES})
    modules.update({f"silver_schemas/{file.name}": file.read_bytes()
                    for file in (ROOT / "schemas/v1").glob("*.json")})
    code, libraries = state / "silver08.zip", state / "dependencies.gluewheels.zip"
    archive(code, modules)
    archive(libraries, {f"wheels/{file.name}": file.read_bytes() for file in dependencies})
    return {path.name: path for path in (JOB_SCRIPT, code, libraries)}


def build_plan(manifest: Json, source: Path, inventory: Json, run_id: str, files: dict[str, Path]) -> Json:
    validate_manifest(manifest)
    bucket, account = manifest["bucket"], inventory["account"]
    if (
        not re.fullmatch(r"[a-z0-9]{6,20}", run_id) or not re.fullmatch(r"[0-9]{12}", account)
        or inventory["bucket"] != bucket or inventory["region"] != REGION
    ):
        raise ValueError("Invalid run ID or Lab 04 inventory")
    name = f"mobility-lab08-{run_id}"
    role = f"AWSGlueServiceRole-{name}"
    source_entry = manifest_entry(manifest, source)
    script = f"scripts/lab08/{run_id}/"
    silver = f"silver/vehicle_telemetry/lab08/{run_id}/"
    quarantine = f"quarantine/lab08/{run_id}/"
    silver_marker = silver.rstrip("/") + "_$folder$"
    # EMRFS mkdirs probes the output directory and each ancestor on commit.
    parents = [str(path) for path in PurePosixPath(silver).parents if path != PurePosixPath(".")]
    parent_probes = [key for path in parents for key in (path, path + "/", path + "_$folder$")]
    logs = f"/aws-glue/lab08/{run_id}"
    entries = {
        name: describe("artifact", script + name, name, files[name].read_bytes())
        for name in ARTIFACT_NAMES
    }
    bucket_arn = f"arn:aws:s3:::{bucket}"
    job_arn = f"arn:aws:glue:{REGION}:{account}:job/{name}"
    log_arns = [f"arn:aws:logs:{REGION}:{account}:log-group:{logs}/{kind}" for kind in ("error", "output")]
    role_arn = f"arn:aws:iam::{account}:role/{role}"
    trust = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Action": "sts:AssumeRole", "Principal": {"Service": "glue.amazonaws.com"},
        "Condition": {"StringEqualsIfExists": {"aws:SourceAccount": account},
                      "ArnEqualsIfExists": {"aws:SourceArn": job_arn}},
    }]}
    inputs = [source_entry, *manifest["objects"], *entries.values()]
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": bucket_arn},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket_arn, "Condition": {
            "StringLike": {"s3:prefix": [silver_marker, *(
                p for prefix in (script, silver, quarantine) for p in (prefix.rstrip("/"), prefix + "*")
            )]},
        }},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket_arn, "Condition": {
            "StringEqualsIfExists": {"s3:prefix": ["", *parent_probes]},
        }},
        {"Effect": "Allow", "Action": "s3:GetObject",
         "Resource": [f"{bucket_arn}/{item['key']}" for item in inputs] + [
             f"{bucket_arn}/{silver.rstrip('/')}", f"{bucket_arn}/{silver}*",
             f"{bucket_arn}/{silver_marker}", *(f"{bucket_arn}/{key}" for key in parent_probes),
         ]},
        {"Effect": "Allow", "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
         "Resource": [f"{bucket_arn}/{silver}*", f"{bucket_arn}/{quarantine}*", f"{bucket_arn}/{silver_marker}"]},
        {"Effect": "Allow", "Action": "s3:DeleteObject",
         "Resource": [f"{bucket_arn}/{silver}_temporary/*", f"{bucket_arn}/{silver}_temporary/"]},
        {"Effect": "Allow", "Action": "logs:CreateLogGroup", "Resource": log_arns},
        {"Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": [arn + ":log-stream:*" for arn in log_arns]},
    ]}
    args = {
        "--bucket": bucket, "--account": account, "--region": REGION,
        "--manifest_key": source_entry["key"], "--manifest_sha256": source_entry["sha256"],
        "--run_id": run_id, "--silver_prefix": silver, "--quarantine_prefix": quarantine,
        "--extra-py-files": f"s3://{bucket}/{script}silver08.zip",
        "--additional-python-modules": f"s3://{bucket}/{script}dependencies.gluewheels.zip",
        "--python-modules-installer-option": "--no-index",
        "--custom-logGroup-prefix": logs,
        "--job-bookmark-option": "job-bookmark-disable",
        "--enable-s3-parquet-optimized-committer": "true",
        "--TempDir": f"s3://{bucket}/{quarantine}tmp/",
        "--job-language": "python",
    }
    tags = {**TAGS, "run-id": run_id}
    job = {
        "Name": name, "Role": role_arn, "GlueVersion": "5.0", "WorkerType": "G.1X",
        "NumberOfWorkers": 2, "MaxRetries": 0, "Timeout": TIMEOUT, "ExecutionClass": "STANDARD",
        "JobRunQueuingEnabled": False, "ExecutionProperty": {"MaxConcurrentRuns": 1},
        "Command": {"Name": "glueetl", "ScriptLocation": f"s3://{bucket}/{script}{JOB_SCRIPT.name}"},
        "NonOverridableArguments": args, "Tags": tags,
    }
    return {
        "account": account, "batch_id": manifest["batch_id"], "bucket": bucket, "run_id": run_id,
        "job": job, "role": role, "trust": trust, "policy": policy, "tags": tags, "logs": logs,
        "manifest": source_entry, "artifacts": entries, "script": script, "silver": silver,
        "quarantine": quarantine, "database": f"mobility_silver_{run_id}",
    }


def table(plan: Json) -> Json:
    return {
        "Name": "vehicle_telemetry", "Description": "Mobility Data Space Silver telemetry v1",
        "TableType": "EXTERNAL_TABLE", "PartitionKeys": columns({"event_date": "string"}),
        "Parameters": {"classification": "parquet", "compressionType": "snappy", "EXTERNAL": "TRUE",
                       "mobility_schema_version": "1.0.0", "mobility_lab": "08", "mobility_run": plan["run_id"]},
        "StorageDescriptor": {
            "Columns": columns(SILVER_FIELDS), "Location": f"s3://{plan['bucket']}/{plan['silver']}",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
            "Compressed": True,
        },
    }


def partition(plan: Json, day: str) -> Json:
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("Invalid partition date")
    descriptor = table(plan)["StorageDescriptor"]
    descriptor["Location"] += f"event_date={day}/"
    return {"Values": [day], "StorageDescriptor": descriptor}
