"""Plan, provision, start and verify the Lab 08 AWS Glue job using the AWS CLI."""

from argparse import ArgumentParser
from datetime import datetime, timezone
import json
from pathlib import Path
from subprocess import SubprocessError
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from infra.glue.lab06 import database_args, json_write, optional, require_fields
from infra.glue.silver_plan import POLICY_NAME, artifacts, build_plan, partition, table
from pipelines.bronze.bronze_data import Json, dump, read_json, verify_bytes
from pipelines.bronze.lab05 import AwsError, Bucket, aws, validated_bucket

TERMINAL = {"SUCCEEDED", "FAILED", "TIMEOUT", "ERROR", "STOPPED", "EXPIRED"}


def ensure_role(plan: Json, policy_name: str = POLICY_NAME) -> None:
    args = ("--role-name", plan["role"])
    required = plan.get("role_arn") or plan["job"]["Role"]
    existing = optional("iam", "get-role", *args, missing="NoSuchEntity")
    if not existing:
        existing = json_write("iam", "create-role", {
            "RoleName": plan["role"], "AssumeRolePolicyDocument": json.dumps(plan["trust"]),
            "Tags": [{"Key": key, "Value": value} for key, value in plan["tags"].items()],
        })
    require_fields(existing["Role"], {"Arn": required, "AssumeRolePolicyDocument": plan["trust"]}, "IAM role")
    tags = {tag["Key"]: tag["Value"] for tag in existing["Role"].get("Tags", [])}
    if tags != plan["tags"] or existing["Role"].get("PermissionsBoundary"):
        raise ValueError("Unexpected role tags or boundary")
    attached = aws("iam", "list-attached-role-policies", *args)["AttachedPolicies"]
    inline = aws("iam", "list-role-policies", *args)["PolicyNames"]
    if attached or set(inline) - {policy_name}:
        raise ValueError("Unexpected existing role policy")
    if policy_name not in inline:
        json_write("iam", "put-role-policy", {
            "RoleName": plan["role"], "PolicyName": policy_name,
            "PolicyDocument": json.dumps(plan["policy"]),
        })
    current = aws("iam", "get-role-policy", *args, "--policy-name", policy_name)
    if current["PolicyDocument"] != plan["policy"]:
        raise ValueError("Existing inline role policy differs from the plan")


def check_job(plan: Json, job: Json) -> None:
    expected = {key: value for key, value in plan["job"].items() if key != "Tags"}
    require_fields(job, expected, "Glue job")


def provision(plan: Json, bucket: Bucket, files: dict[str, Path], policy_name: str = POLICY_NAME) -> Json:
    with TemporaryDirectory() as tmp:
        for name, path in files.items():
            bucket.upload(plan["artifacts"][name], path, Path(tmp) / "artifact")
    ensure_role(plan, policy_name)
    job = plan["job"]
    args = ("--job-name", job["Name"])
    existing = optional("glue", "get-job", *args)
    if not existing:
        for attempt in range(4):
            try:
                json_write("glue", "create-job", job)
                break
            except AwsError as error:
                if not error.has_code("InvalidInputException") or "assum" not in str(error).lower() or attempt == 3:
                    raise
                sleep(4 * 2**attempt)
        existing = aws("glue", "get-job", *args)
    check_job(plan, existing["Job"])
    job_arn = plan["trust"]["Statement"][0]["Condition"]["ArnEqualsIfExists"]["aws:SourceArn"]
    if aws("glue", "get-tags", "--resource-arn", job_arn)["Tags"] != plan["tags"]:
        raise ValueError("Existing job has unexpected tags")
    return existing


def job_runs(plan: Json) -> list[Json]:
    return aws("glue", "get-job-runs", "--job-name", plan["job"]["Name"], "--max-items", "2")["JobRuns"]


def start(plan: Json, bucket: Bucket, state: Path, output_prefixes: tuple[str, ...] | None = None) -> Json:
    check_job(plan, aws("glue", "get-job", "--job-name", plan["job"]["Name"])["Job"])
    if job_runs(plan):
        raise ValueError("Job already ran. Use verify for the existing run.")
    for prefix in output_prefixes if output_prefixes is not None else (plan["silver"], plan["quarantine"]):
        if bucket.call("list-objects-v2", "--prefix", prefix, "--max-keys", "1").get("Contents"):
            raise ValueError("Output prefix already exists")
    marker = state / "start-intent.json"
    with marker.open("xb") as output:
        output.write(dump({"run_id": plan["run_id"], "requested_at": datetime.now(timezone.utc).isoformat()}))
    bucket.call(
        "put-object", "--key", plan["script"] + "start-intent.json", "--body", str(marker),
        "--if-none-match", "*", "--server-side-encryption", "AES256", write=True,
    )
    result = json_write("glue", "start-job-run", {"JobName": plan["job"]["Name"]})
    (state / "start.json").write_bytes(dump(result))
    return {"started": True}


def await_run(plan: Json, state: Path) -> Json:
    deadline = monotonic() + 480
    marker = state / "start.json"
    known = read_json(marker).get("JobRunId") if marker.exists() else None
    while monotonic() < deadline:
        runs = job_runs(plan)
        if len(runs) > 1 or (known and runs and runs[0]["Id"] != known):
            raise ValueError("Job history differs from the recorded start")
        if runs and runs[0]["JobRunState"] in TERMINAL:
            run = runs[0]
            (state / "job-run.json").write_bytes(dump(run))
            if run["JobRunState"] != "SUCCEEDED":
                raise ValueError(f"Glue finished with {run['JobRunState']}. See private job-run.json and CloudWatch logs.")
            return run
        sleep(8)
    raise ValueError("Job is still pending. Resume verify to recover the existing run.")


def ensure_catalog(plan: Json, summary: Json) -> Json:
    account, name = plan["account"], plan["database"]
    args = database_args(plan, name)
    database = {"Name": name, "Description": "Mobility Data Space Lab 08 Silver",
                "Parameters": {"mobility_run": plan["run_id"], "mobility_batch": plan["batch_id"]}}
    existing = optional("glue", "get-database", "--catalog-id", account, "--name", name)
    if not existing:
        json_write("glue", "create-database", {"CatalogId": account, "DatabaseInput": database})
        existing = aws("glue", "get-database", "--catalog-id", account, "--name", name)
    require_fields(existing["Database"], database, "Silver database")

    definition = table(plan)
    table_args = (*args, "--name", definition["Name"])
    existing = optional("glue", "get-table", *table_args)
    if not existing:
        json_write("glue", "create-table", {
            "CatalogId": account, "DatabaseName": name, "TableInput": definition,
        })
        existing = aws("glue", "get-table", *table_args)
    require_fields(existing["Table"], definition, "Silver table")

    part_args = (*args, "--table-name", definition["Name"])
    for day in summary["partitions"]:
        planned = partition(plan, day)
        part = optional("glue", "get-partition", *part_args, "--partition-values", day)
        if not part:
            json_write("glue", "create-partition", {
                "CatalogId": account, "DatabaseName": name, "TableName": definition["Name"], "PartitionInput": planned,
            })
    parts = aws("glue", "get-partitions", *part_args)["Partitions"]
    if {tuple(item["Values"]) for item in parts} != {(day,) for day in summary["partitions"]}:
        raise ValueError("Catalog partitions do not match the reconciliation")
    for item in parts:
        require_fields(item, partition(plan, item["Values"][0]), "Silver partition")
    return {"table": existing["Table"], "partitions": parts}


def verify(plan: Json, bucket: Bucket, state: Path, expected: Json) -> Json:
    run = await_run(plan, state)
    summary_path = state / "summary.json"
    metadata = bucket.call("get-object", "--key", plan["quarantine"] + "summary.json", str(summary_path))
    summary = read_json(summary_path)
    require_fields(summary, {
        "batch_id": plan["batch_id"], "run_id": plan["run_id"], "manifest_sha256": plan["manifest"]["sha256"], **expected,
    }, "reconciliation")
    groups = summary["partitions"]
    if (
        metadata.get("ServerSideEncryption") != "AES256"
        or sum(groups.values()) != summary["silver"]
        or summary["input"] != summary["silver"] + summary["duplicates"] + summary["quarantine"]
        or summary["quarantine"] != sum(summary["quarantine_codes"].values())
    ):
        raise ValueError("Invalid reconciliation or summary encryption")
    objects = bucket.call("list-objects-v2", "--prefix", plan["silver"]).get("Contents", [])
    files = [obj["Key"] for obj in objects if obj["Key"].endswith(".parquet")]
    locations = [partition(plan, day)["StorageDescriptor"]["Location"].split("/", 3)[3] for day in groups]
    folders = sorted(key.rsplit("/", 1)[0] + "/" for key in files)
    if folders != sorted(locations):
        raise ValueError("Expected one Parquet file per event date")
    for key in files:
        head = bucket.call("head-object", "--key", key)
        if head.get("ServerSideEncryption") != "AES256" or not head["ContentLength"]:
            raise ValueError("Unexpected Silver file encryption or size")
    if summary["quarantine"]:
        path = state / "quarantine.ndjson"
        response = bucket.call("get-object", "--key", plan["quarantine"] + "records.ndjson", str(path))
        if response.get("ServerSideEncryption") != "AES256" or len(path.read_bytes().splitlines()) != summary["quarantine"]:
            raise ValueError("Unexpected quarantine encryption or record count")
    (state / "catalog.json").write_bytes(dump(ensure_catalog(plan, summary)))
    (state / "output-inventory.json").write_bytes(dump({"objects": objects, "parquet_files": files}))
    return {**summary, "execution_seconds": run["ExecutionTime"], "dpu_seconds": run.get("DPUSeconds")}


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    for option in ("manifest", "inventory", "state", "wheels"):
        parser.add_argument("--" + option, required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("plan")
    for action in ("provision", "start", "verify"):
        actions.add_parser(action).add_argument("--execute", required=True, action="store_true")
    args = parser.parse_args()
    plan: Json = {}
    try:
        manifest, inventory = map(read_json, (args.manifest, args.inventory))
        plan_path = args.state / "plan.json"
        artifact_dir = args.state / "artifacts"
        if args.action == "plan":
            args.state.mkdir(mode=0o700, parents=True, exist_ok=False)
            artifact_dir.mkdir(mode=0o700)
            generated = artifacts(artifact_dir, args.wheels)
            paths = {name: artifact_dir / name for name in generated}
            for name, path in generated.items():
                if path != paths[name]:
                    paths[name].write_bytes(path.read_bytes())
        else:
            recorded = read_json(plan_path)
            paths = {name: artifact_dir / name for name in recorded["artifacts"]}
            for name, path in paths.items():
                verify_bytes(recorded["artifacts"][name], path.read_bytes())
        plan = build_plan(manifest, args.manifest, inventory, args.run_id, paths)
        with TemporaryDirectory() as temporary:
            if args.action == "plan":
                with plan_path.open("xb") as output:
                    output.write(dump(plan))
                result = {"planned": True, "glue_version": "5.0", "timeout_minutes": plan["job"]["Timeout"]}
            else:
                if recorded != plan:
                    raise ValueError("Current inputs or artifacts differ from the recorded plan")
                bucket = validated_bucket(manifest, inventory)
                bucket.read(plan["manifest"], Path(temporary) / "manifest.json")
                if args.action == "provision":
                    (args.state / "job.json").write_bytes(dump(provision(plan, bucket, paths)))
                    result = {"provisioned": True}
                elif args.action == "start":
                    result = start(plan, bucket, args.state)
                else:
                    result = verify(plan, bucket, args.state, {
                        "input": 7, "silver": 6, "duplicates": 1, "quarantine": 0,
                        "partitions": {"2026-12-06": 6},
                    })
        print(json.dumps({"action": args.action, **result}, sort_keys=True), flush=True)
        return 0
    except (AwsError, KeyError, OSError, SubprocessError, TypeError, ValueError) as error:
        message = str(error)
        if account := plan.get("account"):
            message = message.replace(account, "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
