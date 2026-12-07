"""Apply and verify the Lab 07 Athena workgroup and query suite."""

from argparse import ArgumentParser
import json
from pathlib import Path
import re
from subprocess import SubprocessError
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from infra.athena.query_plan import ENGINE, SCAN_LIMIT, build_plan
from infra.glue.lab06 import get_catalog, json_write, optional, partitions_by_values, require_fields
from pipelines.bronze.bronze_data import Json, dump, read_json, sha256
from pipelines.bronze.lab05 import AwsError, Bucket, aws, manifest_entry, validated_bucket

QUERY_WAIT_SECONDS = 180


def check_source(plan: Json) -> None:
    tables, partitions = get_catalog(plan, plan["source_database"])
    for name, expected in plan["source_tables"].items():
        require_fields(tables[name], expected, name)
        actual = partitions_by_values(partitions[name])
        for partition in plan["source_partitions"][name]:
            require_fields(actual[tuple(partition["Values"])], partition, f"{name} partition")


def workgroup(plan: Json) -> Json:
    try:
        return aws("athena", "get-work-group", "--work-group", plan["group"])["WorkGroup"]
    except AwsError as error:
        if error.has_code("ResourceNotFoundException"):
            return {}
        if error.has_code("InvalidRequestException") and re.search(
            r"work\s*group[^\n]*(?:not found|does not exist|doesn't exist)", str(error), re.IGNORECASE,
        ):
            return {}
        raise


def check_workgroup(plan: Json, current: Json) -> None:
    require_fields(current, {
        "Name": plan["group"], "State": "ENABLED",
        "Description": f"Mobility Data Space Lab {plan.get('lab', '07')} ({plan['run_id']})",
        "Configuration": plan["group_config"],
    }, "Athena workgroup")


def provision(plan: Json) -> Json:
    name = plan["database"]
    lab = plan.get("lab", "07")
    database = {
        "Name": name, "Description": f"Mobility Data Space Lab {lab} Athena",
        "Parameters": {"mobility_lab": lab, "mobility_run": plan["run_id"], "mobility_batch": plan["batch_id"]},
    }
    existing = optional("glue", "get-database", "--catalog-id", plan["account"], "--name", name)
    if existing:
        require_fields(existing["Database"], database, f"Lab {lab} database")
    else:
        json_write("glue", "create-database", {"CatalogId": plan["account"], "DatabaseInput": database})
    current = workgroup(plan)
    if not current:
        json_write("athena", "create-work-group", {
            "Name": plan["group"], "Description": f"Mobility Data Space Lab {lab} ({plan['run_id']})",
            "Configuration": plan["group_config"],
            "Tags": [{"Key": "project", "Value": "mobility-data-space"}, {"Key": "lab", "Value": lab}],
        })
        current = workgroup(plan)
    check_workgroup(plan, current)
    return current


def query_request(plan: Json, query: Json) -> Json:
    request = {
        "WorkGroup": plan["group"], "QueryString": query["sql"],
        "QueryExecutionContext": {"Database": plan["database"], "Catalog": "AwsDataCatalog"},
        "ResultReuseConfiguration": {"ResultReuseByAgeConfiguration": {"Enabled": False}},
    }
    request["ClientRequestToken"] = sha256(dump({
        "account": plan["account"], "step": query["name"], "request": request,
    }))
    return request


def await_query(query_id: str, evidence: Path) -> Json:
    deadline = monotonic() + QUERY_WAIT_SECONDS
    while monotonic() < deadline:
        execution = aws("athena", "get-query-execution", "--query-execution-id", query_id)["QueryExecution"]
        status = execution["Status"]["State"]
        if status in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            evidence.write_bytes(dump(execution))
            if status != "SUCCEEDED":
                reason = execution["Status"].get("StateChangeReason", status)
                raise ValueError(f"{evidence.stem}: {reason}")
            return execution
        sleep(2)
    raise ValueError(f"{evidence.stem} is still running. Repeat run with the same plan to resume verification.")


def rows_from_result(result: Json) -> list[list[str | None]]:
    items = result["ResultSet"]["Rows"]
    return [[cell.get("VarCharValue") for cell in row["Data"]] for row in items[1:]]


def verify_result(plan: Json, query: Json, results: list[list[str | None]], scanned: int) -> None:
    if "expected" in query and results != query["expected"]:
        raise ValueError(f"Unexpected Athena results for {query['name']}")
    if query["name"] == "pruned_empty" and scanned:
        raise ValueError("Athena scanned data for a partition value absent from the exercise table")
    if query["name"] == "explain_partition":
        explain = "\n".join(cell for row in results for cell in row if cell is not None)
        if not all(token in explain for token in ("PARTITION_KEY", "arrival_date", "hour")):
            raise ValueError("Athena EXPLAIN did not show the expected partition keys")
        if not all(day in explain for day, _ in plan["partition_values"]):
            raise ValueError("Athena EXPLAIN did not show the planned arrival dates")


def execute_query(plan: Json, query: Json, state: Path) -> Json:
    name = query["name"]
    request = query_request(plan, query)
    started = json_write("athena", "start-query-execution", request)
    query_id = started["QueryExecutionId"]
    (state / f"{name}-id.json").write_bytes(dump(started))
    execution = await_query(query_id, state / f"{name}-execution.json")
    stats = execution["Statistics"]
    scanned = stats.get("DataScannedInBytes", 0)
    output = execution["ResultConfiguration"].get("OutputLocation", "")
    if (
        execution["WorkGroup"] != plan["group"]
        or execution["EngineVersion"]["EffectiveEngineVersion"] != ENGINE
        or not output.startswith(plan["output"])
        or scanned > SCAN_LIMIT
        or stats.get("ResultReuseInformation", {}).get("ReusedPreviousResult")
    ):
        raise ValueError(f"Unexpected workgroup, engine, destination, scan size or result reuse for {name}")
    if "expected" in query or name == "explain_partition":
        raw = aws("athena", "get-query-results", "--query-execution-id", query_id)
        results = rows_from_result(raw)
        (state / f"{name}-results.json").write_bytes(dump(raw))
        verify_result(plan, query, results, scanned)
    return {"bytes_scanned": scanned, "engine_ms": stats.get("EngineExecutionTimeInMillis", 0),
            "total_ms": stats.get("TotalExecutionTimeInMillis", 0)}


def verify_generated_tables(plan: Json, bucket: Bucket, state: Path) -> None:
    tables, parts = get_catalog(plan, plan["database"])
    if tables.keys() != {"telemetry_json", "telemetry_parquet"}:
        raise ValueError("Unexpected tables in the Lab 07 database")
    source = plan["source_tables"]["telemetry"]
    require_fields(tables["telemetry_json"], {
        "TableType": "EXTERNAL_TABLE", "PartitionKeys": source["PartitionKeys"],
        "StorageDescriptor": {key: source["StorageDescriptor"][key] for key in ("Columns", "Location", "InputFormat")},
    }, "exercise JSON table")
    expected = partitions_by_values(plan["source_partitions"]["telemetry"])
    actual = partitions_by_values(parts["telemetry_json"])
    if actual.keys() != expected.keys():
        raise ValueError("Exercise table partition values differ from the manifest")
    for values, entry in expected.items():
        require_fields(actual[values], {"StorageDescriptor": {"Location": entry["StorageDescriptor"]["Location"]}},
                       "exercise JSON partition")

    parquet = tables["telemetry_parquet"]["StorageDescriptor"]
    prefix = parquet["Location"]
    if not prefix.startswith(plan["output"] + "tables/") or not parquet["InputFormat"].endswith("MapredParquetInputFormat"):
        raise ValueError("Parquet data is outside the expected prefix or has an unexpected input format")
    relative = prefix.removeprefix(f"s3://{plan['bucket']}/").rstrip("/") + "/"
    files = bucket.call("list-objects-v2", "--prefix", relative, "--max-keys", "20", "--no-paginate")
    if files.get("IsTruncated") or not files.get("Contents"):
        raise ValueError("Unexpected number of CTAS output files")
    output = []
    for record in files["Contents"]:
        metadata = bucket.call("head-object", "--key", record["Key"])
        if metadata.get("ServerSideEncryption") != "AES256" or metadata["ContentLength"] <= 0:
            raise ValueError("Unexpected CTAS object size or encryption")
        output.append({"key": record["Key"], "bytes": metadata["ContentLength"], "encryption": "AES256"})
    (state / "catalog.json").write_bytes(dump({"tables": tables, "partitions": parts, "ctas_objects": output}))


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    for option in ("inventory", "manifest", "catalog", "telemetry-evidence", "state"):
        parser.add_argument(f"--{option}", required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("plan")
    for action in ("provision", "run"):
        actions.add_parser(action).add_argument("--execute", required=True, action="store_true")
    args = parser.parse_args()
    plan: Json = {}
    try:
        inventory, manifest, catalog = (read_json(path) for path in (args.inventory, args.manifest, args.catalog))
        plan = build_plan(inventory, manifest, catalog, args.manifest.parent, args.telemetry_evidence, args.run_id)
        plan_path = args.state / "plan.json"
        if args.action == "plan":
            args.state.mkdir(mode=0o700, parents=True, exist_ok=False)
            with plan_path.open("xb") as output:
                output.write(dump(plan))
            result = {"queries": len(plan["queries"]), "expected_partitions": len(plan["partition_values"])}
        else:
            if read_json(plan_path) != plan:
                raise ValueError("Current inputs differ from the recorded plan")
            bucket = validated_bucket(manifest, inventory)
            with TemporaryDirectory() as temporary:
                bucket.read(manifest_entry(manifest, args.manifest), Path(temporary) / "manifest.json")
            check_source(plan)
            if args.action == "provision":
                (args.state / "workgroup.json").write_bytes(dump(provision(plan)))
                result = {"workgroup": "enabled", "scan_limit_bytes": SCAN_LIMIT}
            else:
                check_workgroup(plan, workgroup(plan))
                metrics = {query["name"]: execute_query(plan, query, args.state) for query in plan["queries"]}
                verify_generated_tables(plan, bucket, args.state)
                result = {"queries": len(metrics), "metrics": metrics}
                (args.state / "summary.json").write_bytes(dump(result))
        print(json.dumps({"action": args.action, **result}, sort_keys=True), flush=True)
        return 0
    except (AwsError, OSError, EOFError, ValueError, TypeError, KeyError, SubprocessError) as error:
        message = str(error)
        if account := plan.get("account"):
            message = message.replace(account, "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
