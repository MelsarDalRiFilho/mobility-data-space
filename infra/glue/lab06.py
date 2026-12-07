"""Plan, provision and verify Bronze Data Catalog metadata with the AWS CLI."""

from argparse import ArgumentParser
from datetime import datetime, timezone
import json
from pathlib import Path
from subprocess import SubprocessError
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from infra.glue.catalog_plan import build_plan, compare_schema
from pipelines.bronze.bronze_data import Json, dump, read_json
from pipelines.bronze.lab05 import AwsError, aws, manifest_entry, validated_bucket

ROLE_POLICY = "mobility-lab06-crawler"
WAIT_SECONDS = 600


def optional(service: str, operation: str, *args: str, missing: str = "EntityNotFoundException") -> Json:
    try:
        return aws(service, operation, *args)
    except AwsError as error:
        if not error.has_code(missing):
            raise
        return {}


def json_write(service: str, operation: str, value: Json) -> Json:
    return aws(service, operation, "--cli-input-json", json.dumps(value), write=True)


def database_args(plan: Json, database: str) -> tuple[str, ...]:
    return ("--catalog-id", plan["account"], "--database-name", database)


def require_fields(actual: Json, required: Json, resource: str) -> None:
    for key, expected in required.items():
        value = actual.get(key)
        if isinstance(expected, dict) and isinstance(value, dict):
            require_fields(value, expected, resource)
        elif key == "Location" and isinstance(value, str) and isinstance(expected, str):
            if value.rstrip("/") != expected.rstrip("/"):
                raise ValueError(f"Unexpected {key} for {resource}")
        elif value != expected:
            raise ValueError(f"Unexpected {key} for {resource}")


def ensure_database(plan: Json, name: str) -> None:
    properties = {"Name": name, "Description": "Mobility Data Space Lab 06 Bronze",
                  "Parameters": {"mobility_lab": "06", "mobility_run": plan["run_id"],
                                 "mobility_batch": plan["batch_id"]}}
    existing = optional("glue", "get-database", "--catalog-id", plan["account"], "--name", name)
    if existing:
        require_fields(existing["Database"], properties, "database")
    else:
        json_write("glue", "create-database", {"CatalogId": plan["account"], "DatabaseInput": properties})


def ensure_role(plan: Json) -> None:
    name = ("--role-name", plan["role"])
    role = optional("iam", "get-role", *name, missing="NoSuchEntity")
    if not role:
        json_write("iam", "create-role", {
            "RoleName": plan["role"], "AssumeRolePolicyDocument": json.dumps(plan["trust"]),
            "Tags": [{"Key": key, "Value": value} for key, value in plan["tags"].items()],
        })
    else:
        require_fields(role["Role"], {"Arn": plan["role_arn"],
                                     "AssumeRolePolicyDocument": plan["trust"]}, "IAM role")
        tags = {tag["Key"]: tag["Value"] for tag in role["Role"].get("Tags", [])}
        if tags != plan["tags"]:
            raise ValueError("Existing IAM role has unexpected tags")

    inline = optional("iam", "get-role-policy", *name, "--policy-name", ROLE_POLICY, missing="NoSuchEntity")
    if inline:
        if inline["PolicyDocument"] != plan["policy"]:
            raise ValueError("Existing inline IAM policy differs from the plan")
    else:
        json_write("iam", "put-role-policy", {
            "RoleName": plan["role"], "PolicyName": ROLE_POLICY, "PolicyDocument": json.dumps(plan["policy"]),
        })


def check_crawler(existing: Json, expected: Json) -> None:
    require_fields(existing, {key: expected[key] for key in ("Name", "DatabaseName",
                                                            "SchemaChangePolicy")}, "crawler")
    if existing.get("Role") not in (expected["Role"], expected["Role"].rsplit("/", 1)[-1]):
        raise ValueError("Existing crawler role differs from the plan")
    configured_paths = [target["Path"].rstrip("/") for target in existing["Targets"].get("S3Targets", [])]
    expected_paths = [target["Path"].rstrip("/") for target in expected["Targets"]["S3Targets"]]
    if configured_paths != expected_paths or any(
        value for key, value in existing["Targets"].items() if key != "S3Targets"
    ):
        raise ValueError("Existing crawler targets differ from the plan")
    require_fields(json.loads(existing["Configuration"]), json.loads(expected["Configuration"]), "crawler")
    if existing.get("Schedule", {}).get("ScheduleExpression"):
        raise ValueError("The Lab 06 crawler must run on demand")


def ensure_crawler(plan: Json) -> None:
    expected = plan["crawler"]
    existing = optional("glue", "get-crawler", "--name", expected["Name"])
    if existing:
        check_crawler(existing["Crawler"], expected)
        return
    for delay in (8, 15, 0):
        try:
            json_write("glue", "create-crawler", expected)
            return
        except AwsError as error:
            if not delay or not error.has_code("InvalidInputException") or (
                "Service is unable to assume provided role" not in str(error)
            ):
                raise
            sleep(delay)


def partitions_by_values(partitions: list[Json]) -> dict[tuple[str, ...], Json]:
    return {tuple(partition["Values"]): partition for partition in partitions}


def ensure_tables(plan: Json) -> None:
    database = plan["declared"]
    for name, table in plan["tables"].items():
        existing = optional("glue", "get-table", *database_args(plan, database), "--name", name)
        if existing:
            require_fields(existing["Table"], table, name)
        else:
            json_write("glue", "create-table", {"CatalogId": plan["account"], "DatabaseName": database,
                                               "TableInput": table})
        existing_partitions = partitions_by_values(aws(
            "glue", "get-partitions", *database_args(plan, database), "--table-name", name,
        )["Partitions"])
        missing = []
        for partition in plan["partitions"][name]:
            values = tuple(partition["Values"])
            if values in existing_partitions:
                require_fields(existing_partitions[values], partition, f"{name} partition")
            else:
                missing.append(partition)
        if missing:
            response = json_write("glue", "batch-create-partition", {
                "CatalogId": plan["account"], "DatabaseName": database, "TableName": name,
                "PartitionInputList": missing,
            })
            if response.get("Errors"):
                raise ValueError(f"Glue returned per-partition failures for {name}")


def provision(plan: Json) -> Json:
    for database in (plan["discovery"], plan["declared"]):
        ensure_database(plan, database)
    ensure_tables(plan)
    ensure_role(plan)
    ensure_crawler(plan)
    return {"databases": 2, "declared_tables": len(plan["tables"]), "crawler": "on-demand"}


def list_crawls(name: str) -> list[Json]:
    return aws("glue", "list-crawls", "--crawler-name", name, "--max-results", "5").get("Crawls", [])


def start(plan: Json, state: Path) -> Json:
    name = plan["crawler"]["Name"]
    crawler = aws("glue", "get-crawler", "--name", name)["Crawler"]
    check_crawler(crawler, plan["crawler"])
    if crawler["State"] != "READY" or crawler.get("LastCrawl") or list_crawls(name):
        raise ValueError("Crawler already ran or is busy. Use verify for the existing run.")
    with (state / "start-intent.json").open("xb") as marker:
        marker.write(dump({"requested_at": datetime.now(timezone.utc).isoformat()}))
    aws("glue", "start-crawler", "--name", name, write=True)
    return {"crawler": "started"}


def verify_run(plan: Json, state: Path) -> Json:
    name = plan["crawler"]["Name"]
    if not (state / "start-intent.json").exists():
        raise ValueError("Missing start evidence for this run")
    deadline = monotonic() + WAIT_SECONDS
    while monotonic() < deadline:
        runs = list_crawls(name)
        if len(runs) > 1:
            raise ValueError("More than one crawl was reported for this run")
        if runs and runs[0]["State"] in {"COMPLETED", "FAILED", "STOPPED"}:
            run = runs[0]
            (state / "crawl.json").write_bytes(dump(run))
            if run["State"] != "COMPLETED":
                raise ValueError(f"Crawler finished with {run['State']}. See private crawl evidence.")
            return run
        sleep(10)
    raise ValueError("Timed out awaiting crawler. Resume verification against this run.")


def get_catalog(plan: Json, database: str) -> tuple[dict[str, Json], dict[str, list[Json]]]:
    args = database_args(plan, database)
    tables = {table["Name"]: table for table in aws("glue", "get-tables", *args)["TableList"]}
    parts = {name: aws("glue", "get-partitions", *args, "--table-name", name)["Partitions"]
             for name in tables}
    return tables, parts


def verify(plan: Json, state: Path) -> Json:
    run = verify_run(plan, state)
    declared, declared_parts = get_catalog(plan, plan["declared"])
    discovered, discovered_parts = get_catalog(plan, plan["discovery"])
    (state / "catalog.json").write_bytes(dump(
        {"declared": declared, "declared_partitions": declared_parts,
         "inferred": discovered, "inferred_partitions": discovered_parts},
    ))
    if declared.keys() != plan["tables"].keys() or len(discovered) != 1:
        raise ValueError("Unexpected table set in the Lab 06 catalog")
    for name, table in plan["tables"].items():
        require_fields(declared[name], table, name)
        actual = partitions_by_values(declared_parts[name])
        expected = partitions_by_values(plan["partitions"][name])
        if actual.keys() != expected.keys():
            raise ValueError(f"Unexpected partition set for {name}")
        for values, partition in expected.items():
            require_fields(actual[values], partition, f"{name} partition")

    inferred_name, inferred = next(iter(discovered.items()))
    telemetry = plan["tables"]["telemetry"]
    require_fields(inferred, {
        "TableType": "EXTERNAL_TABLE", "PartitionKeys": telemetry["PartitionKeys"],
        "StorageDescriptor": {"Location": telemetry["StorageDescriptor"]["Location"],
                              "InputFormat": telemetry["StorageDescriptor"]["InputFormat"]},
        "Parameters": {"classification": "json", "compressionType": "gzip"},
    }, "inferred telemetry")
    actual = partitions_by_values(discovered_parts[inferred_name])
    for values, partition in partitions_by_values(plan["partitions"]["telemetry"]).items():
        location = partition["StorageDescriptor"]["Location"]
        if values not in actual:
            raise ValueError("Crawler missed a telemetry partition from the manifest")
        require_fields(actual[values], {"StorageDescriptor": {"Location": location}}, "inferred partition")
    report = compare_schema(declared["telemetry"], inferred)
    if "ingestion_time" in report["missing_in_inferred"] or "payload.event_time" in report["missing_in_inferred"]:
        raise ValueError("Inferred telemetry is missing the required ingestion or event timestamp")
    result = {"declared_tables": len(declared), "inferred_tables": len(discovered),
              "declared_partitions": sum(map(len, declared_parts.values())),
              "inferred_partitions": len(actual), "dpu_hours": run.get("DPUHour"), "schema": report}
    (state / "comparison.json").write_bytes(dump(result))
    return result


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("plan")
    for command in ("provision", "start"):
        actions.add_parser(command).add_argument("--execute", action="store_true", required=True)
    actions.add_parser("verify")
    args = parser.parse_args()
    plan: Json = {}
    try:
        inventory, manifest = read_json(args.inventory), read_json(args.manifest)
        plan = build_plan(manifest, inventory, args.run_id)
        plan_path = args.state / "plan.json"
        if args.action == "plan":
            args.state.mkdir(mode=0o700, parents=True, exist_ok=False)
            with plan_path.open("xb") as output:
                output.write(dump(plan))
            result = {"declared_tables": len(plan["tables"]), "databases": 2,
                      "expected_partitions": sum(map(len, plan["partitions"].values()))}
        else:
            if read_json(plan_path) != plan:
                raise ValueError("Current inputs differ from the recorded plan")
            bucket = validated_bucket(manifest, inventory)
            if args.action == "provision":
                with TemporaryDirectory() as temporary:
                    bucket.read(manifest_entry(manifest, args.manifest), Path(temporary) / "manifest.json")
                result = provision(plan)
            elif args.action == "start":
                result = start(plan, args.state)
            else:
                result = verify(plan, args.state)
        print(json.dumps({"action": args.action, **result}, sort_keys=True), flush=True)
        return 0
    except (AwsError, OSError, ValueError, TypeError, KeyError, SubprocessError) as error:
        message = str(error)
        if account := plan.get("account"):
            message = message.replace(account, "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
