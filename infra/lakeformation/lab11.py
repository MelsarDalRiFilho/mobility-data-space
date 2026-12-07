"""Apply and verify the Lab 11 Iceberg and Lake Formation experiment."""

from argparse import ArgumentParser
from fcntl import LOCK_EX, LOCK_NB, flock
import json
import os
from pathlib import Path
import re
from subprocess import SubprocessError
import sys
from time import monotonic, sleep

from infra.athena.lab07 import rows_from_result, workgroup as describe_workgroup
from infra.athena.query_plan import ENGINE
from infra.glue.lab06 import json_write, optional, require_fields
from infra.lakeformation.lab11_plan import (
    BASE, CONSUMERS, DELTA, FLEET, FLEET_COLUMNS, NORTH, POLICY_NAME, ROUTE, ROUTE_PROOF,
    SCAN_LIMIT, SOUTH, TAGS, Consumer, build_plan, consumer_policy, data_location,
    filter_definition, fleet_proof, fleet_values, policy, resource_plan, s3_access, workgroup,
)
from pipelines.bronze.bronze_data import Json, dump, read_json, sha256
from pipelines.bronze.lab05 import AwsError, Bucket, aws, validated_bucket

ACCESS_ERROR = re.compile(
    r"access\s*denied|not authori[sz]ed|insufficient (?:lake formation )?permission", re.IGNORECASE,
)


def write_evidence(path: Path, value: Json) -> None:
    pending = path.with_suffix(".tmp")
    pending.write_bytes(dump(value))
    pending.replace(path)


class QueryRunner:
    def __init__(
        self, plan: Json, state: Path, participant: str, retry_failed: bool,
        credentials: dict[str, str] | None = None,
    ) -> None:
        self.plan = plan
        self.state = state
        self.group = workgroup(plan, participant)
        self.participant = participant
        self.retry_failed = retry_failed
        self.credentials = credentials

    def call(self, operation: str, *args: str, write: bool = False) -> Json:
        return aws("athena", operation, *args, write=write, credentials=self.credentials)

    def run(
        self, name: str, sql: str, *, read: bool = False, denied: bool = False,
        known_table: str | None = None,
    ) -> list[list[str | None]]:
        evidence = self.state / f"{self.participant}-{name}.json"
        request = {
            "WorkGroup": self.group["Name"], "QueryString": sql,
            "QueryExecutionContext": {"Database": self.plan["database"], "Catalog": "AwsDataCatalog"},
            "ResultReuseConfiguration": {"ResultReuseByAgeConfiguration": {"Enabled": False}},
        }
        digest = sha256(dump(request))
        previous = read_json(evidence) if evidence.exists() else {}
        if previous and previous["request_sha256"] != digest:
            raise ValueError(f"SQL changed for recorded step {self.participant}/{name}")
        attempt = previous.get("attempt", 0)
        if previous.get("unexpected_failure") and self.retry_failed:
            attempt += 1
        if attempt > 3:
            raise ValueError(f"Retry limit reached for {name}")
        request["ClientRequestToken"] = sha256(dump({"step": name, "request": request, "attempt": attempt}))
        started = self.call("start-query-execution", "--cli-input-json", json.dumps(request), write=True)
        query_id = started["QueryExecutionId"]
        record = {"request_sha256": digest, "attempt": attempt, "query_id": query_id}
        write_evidence(evidence, record)
        execution = self.await_execution(query_id)
        status = execution["Status"]
        reason = status.get("StateChangeReason", "")
        success = status["State"] == "SUCCEEDED"
        qualified = f"awsdatacatalog.{self.plan['database']}.{known_table}"
        table_hidden = known_table is not None and reason.startswith("TABLE_NOT_FOUND:") and f"'{qualified}'" in reason
        permission_denied = status["State"] == "FAILED" and (bool(ACCESS_ERROR.search(reason)) or table_hidden)
        stats = execution["Statistics"]
        output = execution["ResultConfiguration"].get("OutputLocation", "")
        if (
            execution["WorkGroup"] != self.group["Name"]
            or execution["EngineVersion"]["EffectiveEngineVersion"] != ENGINE
            or not output.startswith(self.group["Configuration"]["ResultConfiguration"]["OutputLocation"])
            or stats.get("DataScannedInBytes", 0) > SCAN_LIMIT
            or stats.get("ResultReuseInformation", {}).get("ReusedPreviousResult")
        ):
            raise ValueError(f"Unexpected execution configuration for {name}")
        passed = permission_denied if denied else success
        record.update(execution=execution, unexpected_failure=not passed, passed=passed)
        if passed and denied:
            record["authorization"] = "catalog_hidden" if table_hidden else "access_denied"
        if passed and read and not denied:
            result = self.call("get-query-results", "--query-execution-id", query_id)
            record["rows"] = rows_from_result(result)
        write_evidence(evidence, record)
        if not passed:
            raise ValueError(f"{self.participant}/{name}: {reason or status['State']}")
        return record.get("rows", [])

    def await_execution(self, query_id: str) -> Json:
        deadline = monotonic() + 150
        while monotonic() < deadline:
            execution = self.call("get-query-execution", "--query-execution-id", query_id)["QueryExecution"]
            if execution["Status"]["State"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                return execution
            sleep(2)
        raise ValueError("Athena query is still running. Repeat apply to resume observation.")


def expect(name: str, actual: list[list[str | None]], expected: list[list[str | None]]) -> None:
    if actual != expected:
        raise ValueError(f"{name}: query rows differ from the contract")


def provision_workgroup(plan: Json, participant: str) -> None:
    wanted = workgroup(plan, participant)
    current = describe_workgroup({"group": wanted["Name"]})
    if not current:
        json_write("athena", "create-work-group", {
            **wanted, "Tags": [{"Key": key, "Value": value} for key, value in TAGS.items()],
        })
        current = describe_workgroup({"group": wanted["Name"]})
    require_fields(current, {**wanted, "State": "ENABLED"}, wanted["Name"])


def provision_database(plan: Json, bucket: Bucket) -> None:
    name = plan["database"]
    account = plan["account"]
    wanted = {
        "Name": name, "Description": "Mobility Data Space Lab 11",
        "Parameters": {"mobility_lab": "11", "mobility_run": plan["run_id"]},
        "CreateTableDefaultPermissions": [],
    }
    current = optional("glue", "get-database", "--catalog-id", account, "--name", name)
    if not current:
        if bucket.call("list-objects-v2", "--prefix", plan["prefix"], "--max-keys", "1").get("Contents"):
            raise ValueError("Lab 11 prefix already contains objects without its database")
        json_write("glue", "create-database", {"CatalogId": account, "DatabaseInput": wanted})
        current = aws("glue", "get-database", "--catalog-id", account, "--name", name)
    database = current["Database"]
    require_fields({**database, "CreateTableDefaultPermissions": database.get("CreateTableDefaultPermissions", [])},
                   wanted, name)
    remove_default_grant(plan, {"Database": {"CatalogId": account, "Name": name}})


def permissions(plan: Json, **filters: Json) -> list[Json]:
    request = {"CatalogId": plan["account"], **filters}
    return aws("lakeformation", "list-permissions", "--cli-input-json", json.dumps(request))["PrincipalResourcePermissions"]


def remove_default_grant(plan: Json, resource: Json) -> None:
    principal = {"DataLakePrincipalIdentifier": "IAM_ALLOWED_PRINCIPALS"}
    grants = permissions(plan, Resource=resource, Principal=principal)
    for grant in grants:
        json_write("lakeformation", "revoke-permissions", {
            "CatalogId": plan["account"], "Resource": resource, "Principal": principal,
            "Permissions": grant["Permissions"],
            "PermissionsWithGrantOption": grant.get("PermissionsWithGrantOption", []),
        })
    if permissions(plan, Resource=resource, Principal=principal):
        raise ValueError("IAMAllowedPrincipals still has access to the Lab 11 resource")


def check_registration(plan: Json, *, required: bool = False) -> Json:
    target = f"arn:aws:s3:::{plan['bucket']}/{plan['prefix']}data"
    overlaps = []
    for resource in aws("lakeformation", "list-resources").get("ResourceInfoList", []):
        current = resource["ResourceArn"].rstrip("/")
        if current == target or current.startswith(target + "/") or target.startswith(current + "/"):
            overlaps.append(resource)
    if overlaps:
        if len(overlaps) != 1:
            raise ValueError("Overlapping Lake Formation registrations")
        require_fields(overlaps[0], {"ResourceArn": target, "RoleArn": role_arn(plan, "storage"),
                                     "HybridAccessEnabled": False}, "Lab 11 data location")
    elif required:
        raise ValueError("Lab 11 data location is not registered")
    return overlaps[0] if overlaps else {}


def role_arn(plan: Json, participant: str) -> str:
    return f"arn:aws:iam::{plan['account']}:role/{plan['name']}-{participant}"


def ensure_role(plan: Json, participant: str, principal: Json, access: Json) -> str:
    arn = role_arn(plan, participant)
    name = arn.rsplit("/", 1)[1]
    trust = policy({"Effect": "Allow", "Principal": principal, "Action": "sts:AssumeRole"})
    current = optional("iam", "get-role", "--role-name", name, missing="NoSuchEntity")
    if not current:
        current = json_write("iam", "create-role", {
            "RoleName": name, "AssumeRolePolicyDocument": json.dumps(trust),
            "Tags": [{"Key": key, "Value": value} for key, value in TAGS.items()],
        })
    role = current["Role"]
    require_fields(role, {"Arn": arn, "AssumeRolePolicyDocument": trust}, name)
    tags = {tag["Key"]: tag["Value"] for tag in role.get("Tags", [])}
    require_fields(tags, TAGS, name)
    attached = aws("iam", "list-attached-role-policies", "--role-name", name)
    inline = aws("iam", "list-role-policies", "--role-name", name)
    if attached["AttachedPolicies"] or set(inline["PolicyNames"]) - {POLICY_NAME}:
        raise ValueError(f"Unexpected permissions on {name}")
    params = ("--role-name", name, "--policy-name", POLICY_NAME)
    current_policy = optional("iam", "get-role-policy", *params, missing="NoSuchEntity")
    if not current_policy:
        json_write("iam", "put-role-policy", {
            "RoleName": name, "PolicyName": POLICY_NAME, "PolicyDocument": json.dumps(access),
        })
        current_policy = aws("iam", "get-role-policy", *params)
    require_fields(current_policy, {"PolicyDocument": access}, name)
    return arn


def register(plan: Json) -> Json:
    arn = ensure_role(plan, "storage", {"Service": "lakeformation.amazonaws.com"}, policy(
        *s3_access(plan, f"{plan['prefix']}data/", ["s3:GetObject"]),
    ))
    if not check_registration(plan):
        json_write("lakeformation", "register-resource", {
            "ResourceArn": f"arn:aws:s3:::{plan['bucket']}/{plan['prefix']}data",
            "RoleArn": arn, "HybridAccessEnabled": False, "ExpectedResourceOwnerAccount": plan["account"],
        })
    return check_registration(plan, required=True)


def ensure_grant(plan: Json, arn: str, resource: Json, permission: str) -> None:
    principal = {"DataLakePrincipalIdentifier": arn}
    for attempt in range(5):
        grants = permissions(plan, Principal=principal, Resource=resource)
        if grants and len(grants) == 1 and grants[0]["Permissions"] == [permission] and not grants[0].get(
            "PermissionsWithGrantOption"
        ):
            return
        if grants:
            raise ValueError(f"Unexpected Lake Formation grants for {arn}")
        if attempt == 0:
            json_write("lakeformation", "grant-permissions", {
                "CatalogId": plan["account"], "Principal": principal,
                "Resource": resource, "Permissions": [permission],
            })
        sleep(2)
    raise ValueError(f"Lake Formation grant could not be verified for {arn}")


def share(plan: Json, name: str, consumer: Consumer, caller: str) -> str:
    arn = ensure_role(plan, name, {"AWS": caller}, consumer_policy(plan, name))
    provision_workgroup(plan, name)
    definition = filter_definition(plan, name, consumer)
    identifier = {key: value for key, value in definition.items() if key not in {"RowFilter", "ColumnNames"}}
    current = optional("lakeformation", "get-data-cells-filter", "--cli-input-json", json.dumps(identifier))
    if not current:
        json_write("lakeformation", "create-data-cells-filter", {"TableData": definition})
        current = aws("lakeformation", "get-data-cells-filter", "--cli-input-json", json.dumps(identifier))
    actual_filter = current["DataCellsFilter"]
    require_fields(actual_filter, {**identifier, "RowFilter": definition["RowFilter"]}, name)
    if sorted(actual_filter.get("ColumnNames", [])) != sorted(definition["ColumnNames"]):
        raise ValueError(f"Unexpected columns on the {name} data filter")
    ensure_grant(plan, arn, {"Database": {"CatalogId": plan["account"], "Name": plan["database"]}}, "DESCRIBE")
    ensure_grant(plan, arn, {"DataCellsFilter": identifier}, "SELECT")
    return arn


def assume(plan: Json, arn: str) -> dict[str, str]:
    for attempt in range(5):
        try:
            response = aws("sts", "assume-role", "--role-arn", arn, "--role-session-name", "lab11-proof",
                           "--duration-seconds", "900")
            credentials = response["Credentials"]
            identity = aws("sts", "get-caller-identity", credentials=credentials)
            expected = f"arn:aws:sts::{plan['account']}:assumed-role/{arn.rsplit('/', 1)[-1]}/lab11-proof"
            if identity["Arn"] != expected or identity["Account"] != plan["account"]:
                raise ValueError("STS did not return the intended consumer identity")
            return credentials
        except AwsError as error:
            if not ACCESS_ERROR.search(str(error)) or attempt == 4:
                raise
            sleep(2)
    raise ValueError("Could not assume consumer role")


def publish(plan: Json, runner: QueryRunner) -> str:
    fleet_location = data_location(plan, FLEET)
    runner.run("create-fleet", f"""CREATE TABLE {FLEET} (
        event_date date, operator_id string, vehicle_id string, sample_count bigint, average_speed_kmh double,
        distance_km decimal(14,4), fuel_l decimal(14,4), energy_kwh decimal(14,4)
    ) LOCATION '{fleet_location}' TBLPROPERTIES ('table_type'='ICEBERG', 'format'='PARQUET')""")
    runner.run("baseline", f"INSERT INTO {FLEET} VALUES {fleet_values(BASE)}")
    snapshot = runner.run("snapshot", f'SELECT snapshot_id FROM "{FLEET}$snapshots"', read=True)
    if len(snapshot) != 1 or not snapshot[0][0] or not snapshot[0][0].isdigit():
        raise ValueError("Expected one valid baseline Iceberg snapshot")
    statement = f"""MERGE INTO {FLEET} AS target
        USING (VALUES {fleet_values(DELTA)}) AS source ({', '.join(FLEET_COLUMNS)})
        ON target.event_date = source.event_date AND target.operator_id = source.operator_id
           AND target.vehicle_id = source.vehicle_id
        WHEN MATCHED AND (target.sample_count IS DISTINCT FROM source.sample_count
            OR target.average_speed_kmh IS DISTINCT FROM source.average_speed_kmh
            OR target.distance_km IS DISTINCT FROM source.distance_km
            OR target.fuel_l IS DISTINCT FROM source.fuel_l
            OR target.energy_kwh IS DISTINCT FROM source.energy_kwh)
        THEN UPDATE SET sample_count = source.sample_count, average_speed_kmh = source.average_speed_kmh,
            distance_km = source.distance_km, fuel_l = source.fuel_l, energy_kwh = source.energy_kwh
        WHEN NOT MATCHED THEN INSERT ({', '.join(FLEET_COLUMNS)})
        VALUES ({', '.join(f"source.{column}" for column in FLEET_COLUMNS)})"""
    runner.run("merge", statement)
    fleet_order = " ORDER BY event_date, operator_id, vehicle_id"
    fleet_select = f"SELECT {', '.join(FLEET_COLUMNS)} FROM {FLEET}{fleet_order}"
    expected = fleet_proof(CONSUMERS["north"]) + fleet_proof(CONSUMERS["south"])
    expect("Merge", runner.run("merged-content", fleet_select, read=True), expected)
    runner.run("repeat-merge", statement)
    expect("Repeat MERGE", runner.run("repeated-content", fleet_select, read=True), expected)
    runner.run("evolve-schema", f"ALTER TABLE {FLEET} ADD COLUMNS (quality_status string)")
    corrected = f"WHERE operator_id = '{NORTH}' AND vehicle_id = 'diesel-a'"
    expect("Current snapshot", runner.run(
        "current", f"SELECT average_speed_kmh, quality_status FROM {FLEET} {corrected}", read=True,
    ), [["31.5", None]])
    expect("Historical snapshot", runner.run(
        "history", f"SELECT average_speed_kmh FROM {FLEET} FOR VERSION AS OF {snapshot[0][0]} {corrected}", read=True,
    ), [["36.0"]])
    runner.run("publish-routes", f"""CREATE TABLE {ROUTE} WITH (
        table_type = 'ICEBERG', is_external = false, format = 'PARQUET', location = '{data_location(plan, ROUTE)}'
    ) AS SELECT event_date,
        CASE WHEN event_date = DATE '2026-01-01' THEN 'route-a' ELSE 'route-b' END AS route_id,
        SUM(sample_count) AS sample_count, SUM(distance_km) AS distance_km
    FROM {FLEET} GROUP BY 1, 2""")
    rows = runner.run("source-file", f'SELECT DISTINCT "$path" FROM {FLEET} ORDER BY 1 LIMIT 1', read=True)
    if len(rows) != 1 or not rows[0][0] or not rows[0][0].startswith(fleet_location):
        raise ValueError("Athena did not identify an expected source data object")
    return rows[0][0].removeprefix(f"s3://{plan['bucket']}/")


def prove(plan: Json, runner: QueryRunner, role: str, consumer: Consumer, source: str) -> Json:
    order_by = ", ".join(consumer.columns[0:2])
    columns = ", ".join(consumer.columns)
    if role in {"north", "south"}:
        order_by = "event_date, operator_id, vehicle_id"
    query = f"SELECT {columns} FROM {consumer.table} ORDER BY {order_by}"
    expected = fleet_proof(consumer) if consumer.operator else ROUTE_PROOF
    expect(role, runner.run("allowed", query, read=True), expected)
    other = ROUTE if consumer.table == FLEET else FLEET
    runner.run("ungranted-product", f"SELECT * FROM {other} LIMIT 1", denied=True, known_table=other)
    if consumer.table == FLEET:
        runner.run("restricted-column", f"SELECT quality_status FROM {FLEET} LIMIT 1", denied=True)
    if role in {"north", "south"}:
        neighbor = SOUTH if consumer.operator == NORTH else NORTH
        expect(role, runner.run("other-operator", f"SELECT count(*) FROM {FLEET} WHERE operator_id = '{neighbor}'",
                                read=True), [["0"]])
    try:
        aws("s3api", "head-object", "--bucket", plan["bucket"], "--expected-bucket-owner", plan["account"],
            "--key", source, credentials=runner.credentials)
    except AwsError as error:
        if not (error.has_code("403") or ACCESS_ERROR.search(str(error))):
            raise
    else:
        raise ValueError(f"{role} gained direct access to a source object")
    return {"rows": len(expected), "ungranted_product_denied": True, "direct_s3_denied": True,
            "restricted_column_denied": consumer.table == FLEET, "other_operator_hidden": role in {"north", "south"}}


def apply(plan: Json, state: Path, retry_failed: bool) -> Json:
    allowlisted_plan = resource_plan(plan["account"], plan["bucket"], plan["run_id"])
    if plan != allowlisted_plan:
        raise ValueError("Saved plan differs from the dedicated Lab 11 resource scope")
    bucket = validated_bucket(plan, plan)
    identity = aws("sts", "get-caller-identity")
    caller_name = identity["Arn"].split("/")[-2]
    caller = aws("iam", "get-role", "--role-name", caller_name)["Role"]["Arn"]
    settings = aws("lakeformation", "get-data-lake-settings", "--catalog-id", plan["account"])["DataLakeSettings"]
    check_registration(plan)
    provision_database(plan, bucket)
    provision_workgroup(plan, "publisher")
    key = publish(plan, QueryRunner(plan, state, "publisher", retry_failed))
    bucket.call("head-object", "--key", key)
    for table in (FLEET, ROUTE):
        resource = {"Table": {"CatalogId": plan["account"], "DatabaseName": plan["database"], "Name": table}}
        remove_default_grant(plan, resource)
    registration = register(plan)
    catalog = {}
    for table in (FLEET, ROUTE):
        current = aws("glue", "get-table", "--catalog-id", plan["account"], "--database-name", plan["database"],
                      "--name", table)["Table"]
        require_fields(current, {"Name": table, "IsRegisteredWithLakeFormation": True,
                                 "StorageDescriptor": {"Location": data_location(plan, table)}}, table)
        catalog[table] = current
    write_evidence(state / "catalog.json", catalog)
    roles = {name: share(plan, name, consumer, caller) for name, consumer in CONSUMERS.items()}
    write_evidence(state / "resources.json", {
        "database": plan["database"], "registration": registration, "consumer_roles": roles,
        "workgroups": [workgroup(plan, name)["Name"] for name in ("publisher", *CONSUMERS)],
    })
    proofs = {}
    for name, consumer in CONSUMERS.items():
        runner = QueryRunner(plan, state, name, retry_failed, assume(plan, roles[name]))
        proofs[name] = prove(plan, runner, name, consumer, key)
        write_evidence(state / f"proof-{name}.json", proofs[name])
        print(json.dumps({"phase": "authorization", "participant": name, **proofs[name]}), flush=True)
    if aws("lakeformation", "get-data-lake-settings", "--catalog-id", plan["account"])["DataLakeSettings"] != settings:
        raise ValueError("Account-wide Lake Formation settings changed during the run")
    queries = [read_json(path) for path in state.glob("*.json") if path.stem.split("-")[0] in ("publisher", *CONSUMERS)]
    return {"participants": proofs, "queries": len(queries),
            "bytes_scanned": sum(query["execution"]["Statistics"].get("DataScannedInBytes", 0) for query in queries)}


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    plan_args = actions.add_parser("plan")
    plan_args.add_argument("--lab10-state", type=Path, required=True)
    plan_args.add_argument("--run-id", required=True)
    apply_args = actions.add_parser("apply")
    apply_args.add_argument("--execute", action="store_true", required=True)
    apply_args.add_argument("--retry-failed", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    plan: Json = {}
    try:
        if args.action == "plan":
            plan = build_plan(args.lab10_state, args.run_id)
            args.state.mkdir(mode=0o700, parents=True, exist_ok=False)
            write_evidence(args.state / "plan.json", plan)
            report = {"planned": True, "participants": list(CONSUMERS)}
        else:
            with (args.state / ".apply.lock").open("a") as lock:
                try:
                    flock(lock, LOCK_EX | LOCK_NB)
                except BlockingIOError as error:
                    raise ValueError("This Lab 11 state already has an active apply") from error
                plan = read_json(args.state / "plan.json")
                report = apply(plan, args.state, args.retry_failed)
                write_evidence(args.state / "summary.json", report)
        print(json.dumps({"action": args.action, **report}, sort_keys=True), flush=True)
        return 0
    except (AwsError, KeyError, OSError, SubprocessError, TypeError, ValueError) as error:
        message = str(error)
        if account := plan.get("account"):
            message = message.replace(account, "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
