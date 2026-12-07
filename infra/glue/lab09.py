"""Provision and reconcile Gold publication for the Lab 08 reference batch."""

from argparse import ArgumentParser
from copy import deepcopy
import json
from pathlib import Path
import re
from subprocess import SubprocessError
import sys

from infra.athena.lab07 import check_source, execute_query, provision as provision_athena
from infra.glue.gold_plan import FILES, POLICY_NAME, build_plan, package, table
from infra.glue.lab06 import database_args, json_write, optional, require_fields
from infra.glue.lab08 import await_run, provision as provision_glue, start
from pipelines.bronze.bronze_data import Json, dump, read_json, verify_bytes
from pipelines.bronze.lab05 import REGION, AwsError, Bucket, aws, validated_bucket
from pipelines.gold.metrics import FACTS


def verify_inputs(plan: Json, bucket: Bucket) -> None:
    check_source(plan)
    for item in plan["inputs"]:
        head = bucket.call("head-object", "--key", item["Key"], "--if-match", item["ETag"])
        require_fields(head, {"ContentLength": item["Size"], "ETag": item["ETag"], "ServerSideEncryption": "AES256"},
                       "Silver object")


def catalog_table(plan: Json, name: str, objects: list[Json]) -> Json:
    definition = table(plan, name)
    prefix = plan["outputs"][name]
    keys = [item["Key"] for item in objects if item["Key"].endswith(".parquet")]
    folder_pattern = r"event_date=(\d{4}-\d{2}-\d{2})/" if name in FACTS else ""
    pattern = re.compile(re.escape(prefix) + folder_pattern + r"part-[a-zA-Z0-9._-]+\.parquet")
    matched = [pattern.fullmatch(key) for key in keys]
    if not matched or not all(matched):
        raise ValueError(f"Unexpected file layout for {name}")
    if name in FACTS:
        if sorted(match[1] for match in matched if match) != sorted(plan["days"]):
            raise ValueError(f"Expected one file per partition of {name}")
    elif len(keys) != 1:
        raise ValueError(f"Expected one dimension file in {name}")

    args = database_args(plan, plan["database"])
    write_args = {"CatalogId": plan["account"], "DatabaseName": plan["database"]}
    get_args = (*args, "--name", name)
    existing = optional("glue", "get-table", *get_args)
    if not existing:
        json_write("glue", "create-table", {**write_args, "TableInput": definition})
        existing = aws("glue", "get-table", *get_args)
    require_fields(existing["Table"], definition, name)
    partitions = []
    if name in FACTS:
        part_args = (*args, "--table-name", name)
        for day in sorted(plan["days"]):
            descriptor = deepcopy(definition["StorageDescriptor"])
            descriptor["Location"] += f"event_date={day}/"
            expected = {"Values": [day], "StorageDescriptor": descriptor}
            get_part_args = (*part_args, "--partition-values", day)
            part = optional("glue", "get-partition", *get_part_args)
            if not part:
                json_write("glue", "create-partition", {
                    **write_args, "TableName": name, "PartitionInput": expected,
                })
                part = aws("glue", "get-partition", *get_part_args)
            require_fields(part["Partition"], expected, f"{name} partition")
            partitions.append(part["Partition"])
        actual = aws("glue", "get-partitions", *part_args)["Partitions"]
        if {tuple(part["Values"]) for part in actual} != {(day,) for day in plan["days"]}:
            raise ValueError(f"Unexpected catalog partitions for {name}")
    return {"table": existing["Table"], "partitions": partitions}


def queries(plan: Json) -> list[Json]:
    database = plan["database"]
    silver = plan["source_database"]
    if plan["days"] != {"2026-12-06": 6}:
        raise ValueError("The verified LAB 09 reference is the six-row Silver batch of 2026-12-06")
    return [
        {"name": "create_route_view", "sql": plan["view_sql"]},
        {"name": "fleet_metrics", "sql": f"""
            SELECT event_date, operator_id, vehicle_id, sample_count, distance_intervals, fuel_intervals,
                energy_intervals, CAST(avg_speed_kmh AS DECIMAL(16,4)),
                CAST(avg_occupancy_pct AS DECIMAL(16,4)), CAST(observed_distance_km AS DECIMAL(16,4)),
                CAST(observed_fuel_l AS DECIMAL(16,4)), CAST(observed_energy_kwh AS DECIMAL(16,4)),
                CAST(electric_kwh_per_km AS DECIMAL(16,4))
            FROM {database}.fleet_daily_kpi ORDER BY event_date, operator_id, vehicle_id
        """, "expected": [
            ["2026-12-06", "operator-01", "diesel-bus-001", "3", "2", "2", "0",
             "36.0000", "0.0000", "0.2000", "0.0840", None, None],
            ["2026-12-06", "operator-02", "electric-bus-001", "3", "2", "0", "2",
             "22.6667", "48.4848", "0.1322", None, "0.1785", "1.3502"],
        ]},
        {"name": "route_metrics", "sql": f"""
            SELECT event_date, operator_id, route_id, vehicle_count, sample_count,
                CAST(avg_speed_kmh AS DECIMAL(16,4)), CAST(avg_occupancy_pct AS DECIMAL(16,4)),
                CAST(observed_distance_km AS DECIMAL(16,4)), CAST(observed_fuel_l AS DECIMAL(16,4)),
                CAST(observed_energy_kwh AS DECIMAL(16,4)), CAST(electric_kwh_per_km AS DECIMAL(16,4))
            FROM {database}.v_route_performance ORDER BY event_date, operator_id, route_id
        """, "expected": [
            ["2026-12-06", "operator-01", "route-01", "1", "3", "36.0000", "0.0000", "0.2000", "0.0840", None, None],
            ["2026-12-06", "operator-02", "route-02", "1", "3", "22.6667", "48.4848", "0.1322", None, "0.1785", "1.3502"],
        ]},
        {"name": "reconcile", "sql": f"""
            SELECT
                (SELECT count(*) FROM {silver}.vehicle_telemetry WHERE event_date = '2026-12-06'),
                (SELECT sum(sample_count) FROM {database}.fleet_daily_kpi),
                (SELECT sum(sample_count) FROM {database}.route_activity_daily),
                (SELECT count(*) FROM {database}.dim_operator),
                (SELECT count(*) FROM {database}.dim_vehicle),
                (SELECT count(*) FROM {database}.dim_route)
        """, "expected": [["6", "6", "6", "2", "2", "2"]]},
    ]


def verify(plan: Json, bucket: Bucket, state: Path) -> Json:
    run = await_run(plan, state)
    verify_inputs(plan, bucket)
    planned_queries = queries(plan)
    (state / "workgroup.json").write_bytes(dump(provision_athena(plan)))
    inventory, catalog = {}, {}
    for name, prefix in plan["outputs"].items():
        objects = bucket.call("list-objects-v2", "--prefix", prefix).get("Contents", [])
        for item in objects:
            if item["Key"].endswith(".parquet"):
                head = bucket.call("head-object", "--key", item["Key"])
                require_fields(head, {"ServerSideEncryption": "AES256", "ContentLength": item["Size"]}, name)
                if not item["Size"]:
                    raise ValueError(f"Empty Parquet file in {name}")
        inventory[name] = objects
        catalog[name] = catalog_table(plan, name, objects)
    (state / "output-inventory.json").write_bytes(dump(inventory))
    (state / "catalog.json").write_bytes(dump(catalog))
    metrics = {query["name"]: execute_query(plan, query, state) for query in planned_queries}
    view = aws("glue", "get-table", *database_args(plan, plan["database"]), "--name", "v_route_performance")["Table"]
    require_fields(view, {"TableType": "VIRTUAL_VIEW"}, "Gold route view")
    (state / "view.json").write_bytes(dump(view))
    return {"tables": len(catalog), "views": 1, "queries": metrics,
            "execution_seconds": run["ExecutionTime"], "dpu_seconds": run.get("DPUSeconds")}


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--silver-state", required=True, type=Path)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("plan")
    for name in ("provision", "start", "verify"):
        actions.add_parser(name).add_argument("--execute", required=True, action="store_true")
    args = parser.parse_args()
    plan = {}
    try:
        artifacts = args.state / "artifacts"
        plan_path = args.state / "plan.json"
        if args.action == "plan":
            args.state.mkdir(mode=0o700, parents=True, exist_ok=False)
            artifacts.mkdir(mode=0o700)
            files = package(artifacts)
            plan = build_plan(args.silver_state, args.run_id, files)
            planned_queries = queries(plan)
            with plan_path.open("xb") as handle:
                handle.write(dump(plan))
            result = {"tables": len(plan["outputs"]), "queries": len(planned_queries), "planned": True}
        else:
            plan = read_json(plan_path)
            files = {name: artifacts / name for name in FILES}
            for name, path in files.items():
                verify_bytes(plan["artifacts"][name], path.read_bytes())
            if plan != build_plan(args.silver_state, args.run_id, files):
                raise ValueError("Current inputs differ from the recorded Gold plan")
            endpoint = {key: plan[key] for key in ("account", "bucket")}
            bucket = validated_bucket(endpoint, {**endpoint, "region": REGION})
            if args.action == "provision":
                verify_inputs(plan, bucket)
                job = provision_glue(plan, bucket, files, POLICY_NAME)
                (args.state / "job.json").write_bytes(dump(job))
                result = {"provisioned": True}
            elif args.action == "start":
                verify_inputs(plan, bucket)
                result = start(plan, bucket, args.state, (*plan["outputs"].values(), plan["temp"]))
            else:
                result = verify(plan, bucket, args.state)
                (args.state / "summary.json").write_bytes(dump(result))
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
