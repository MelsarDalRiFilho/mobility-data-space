"""Provision and verify the isolated Lab 12 production-readiness experiment."""

from argparse import ArgumentParser
from datetime import datetime, timedelta, timezone
from fcntl import LOCK_EX, LOCK_NB, flock
import json
import os
from pathlib import Path
import re
from subprocess import SubprocessError
import sys
from time import monotonic, sleep

from infra.glue.lab06 import json_write, optional, require_fields
from infra.glue.lab08 import ensure_role
from infra.lakeformation.lab11_plan import workgroup
from infra.observability.terraform import adopt, monitor, monitoring_targets
from infra.orchestration.lab10_plan import NAMES, prepare
from infra.orchestration.resources import allow, provision, tags
from infra.orchestration.verification import publication_checks
from pipelines.bronze.bronze_data import Json, dump, read_json, verify_bytes
from pipelines.bronze.lab05 import AwsError, REGION, aws, validated_bucket

ISSUER = "token.actions.githubusercontent.com"
AUDIENCE = "sts.amazonaws.com"
POLICY = "mobility-lab12-deploy"


def cloud_scope(plan: Json) -> None:
    run = plan["run_id"]
    prefix = f"lab-tests/12/{run}/"
    names = {name: f"mobility-lab12-{run}-{name}" for name in NAMES}
    if not re.fullmatch(r"[a-z0-9]{6,16}", run) or plan.get("lab") != "12" or (
        plan["prefix"] != prefix or plan["resources"] != names
    ):
        raise ValueError("Saved plan differs from the dedicated Lab 12 scope")
    for entry in (*plan["artifacts"], plan["initial_checkpoint"]):
        source = Path(entry["source"])
        if not entry["key"].startswith(prefix) or source.is_absolute() or ".." in source.parts:
            raise ValueError("Artifact is outside the dedicated Lab 12 scope")


def deploy_role_spec(plan: Json, repository: str, subject_prefix: str | None = None) -> Json:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository):
        raise ValueError("Expected GitHub repository as owner/name")
    prefix = subject_prefix or f"repo:{repository}"
    owner, repo = map(re.escape, repository.split("/"))
    if prefix != f"repo:{repository}" and not re.fullmatch(rf"repo:{owner}@[1-9][0-9]*/{repo}@[1-9][0-9]*", prefix):
        raise ValueError("OIDC subject prefix must identify the exact GitHub repository")
    run = plan["run_id"]
    account = plan["account"]
    name = f"mobility-lab12-{run}-deploy"
    alarms, groups = monitoring_targets(run)
    arn = f"arn:aws:iam::{account}:oidc-provider/{ISSUER}"
    bucket = f"arn:aws:s3:::{plan['bucket']}"
    key = f"{plan['prefix']}terraform/monitoring.tfstate"
    alarm_arns = [f"arn:aws:cloudwatch:{REGION}:{account}:alarm:{alarm}" for alarm in alarms]
    log_arns = [f"arn:aws:logs:{REGION}:{account}:log-group:{group}{suffix}"
                for group in groups for suffix in ("", ":*")]
    return {
        "role": name, "role_arn": f"arn:aws:iam::{account}:role/{name}", "tags": {**tags(plan), "run-id": run},
        "trust": {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Federated": arn}, "Action": "sts:AssumeRoleWithWebIdentity",
            "Condition": {"StringEquals": {f"{ISSUER}:aud": AUDIENCE,
                                           f"{ISSUER}:sub": f"{prefix}:ref:refs/heads/main"}},
        }]},
        "policy": {"Version": "2012-10-17", "Statement": [
            allow("s3:GetBucketLocation", bucket),
            allow("s3:ListBucket", bucket, Condition={"StringLike": {"s3:prefix": [
                key, f"{key}.tflock", f"{plan['prefix']}terraform/", "env:/",
            ]}}),
            allow(["s3:GetObject", "s3:PutObject"], [f"{bucket}/{key}", f"{bucket}/{key}.tflock"]),
            allow("s3:DeleteObject", f"{bucket}/{key}.tflock"),
            allow(["cloudwatch:DescribeAlarms", "logs:DescribeLogGroups"], "*"),
            allow(["cloudwatch:PutMetricAlarm", "cloudwatch:ListTagsForResource", "cloudwatch:TagResource",
                   "cloudwatch:UntagResource"], alarm_arns),
            allow(["logs:CreateLogGroup", "logs:PutRetentionPolicy", "logs:ListTagsForResource",
                   "logs:TagResource", "logs:UntagResource"], log_arns),
        ]},
    }


def provision_deploy_role(plan: Json, repository: str, subject_prefix: str | None = None) -> str:
    spec = deploy_role_spec(plan, repository, subject_prefix)
    provider = spec["trust"]["Statement"][0]["Principal"]["Federated"]
    arguments = ("--open-id-connect-provider-arn", provider)
    current = optional("iam", "get-open-id-connect-provider", *arguments, missing="NoSuchEntity")
    if not current:
        json_write("iam", "create-open-id-connect-provider", {
            "Url": f"https://{ISSUER}", "ClientIDList": [AUDIENCE],
            "Tags": [{"Key": key, "Value": value} for key, value in tags(plan).items()],
        })
        current = aws("iam", "get-open-id-connect-provider", *arguments)
    if current["Url"] != ISSUER or AUDIENCE not in current["ClientIDList"]:
        raise ValueError("GitHub OIDC provider does not advertise the approved AWS audience")
    legacy = deploy_role_spec(plan, repository)
    existing = optional("iam", "get-role", "--role-name", spec["role"], missing="NoSuchEntity")
    if spec["trust"] != legacy["trust"] and existing and existing["Role"]["AssumeRolePolicyDocument"] == legacy["trust"]:
        ensure_role(legacy, POLICY)
        json_write("iam", "update-assume-role-policy", {
            "RoleName": spec["role"], "PolicyDocument": json.dumps(spec["trust"]),
        })
    ensure_role(spec, POLICY)
    return spec["role_arn"]


def verify_quality(checkpoint: Json) -> None:
    for row in checkpoint["days"].values():
        if row["input"] != sum(row[key] for key in ("silver", "duplicate", "quarantine")):
            raise ValueError("The input, Silver, duplicates and quarantine counts do not reconcile")
        if row["quarantine"] != 0:
            raise ValueError("The intended clean fixture produced quarantined records")


def observability_signals(plan: Json, resources: Json, state: Path) -> Json:
    baseline = read_json(state / "baseline-execution.json")
    start = datetime.fromisoformat(baseline["startDate"].replace("Z", "+00:00")) - timedelta(minutes=1)
    failure = read_json(state / "failure-execution.json")
    failure_end = datetime.fromisoformat(failure["stopDate"].replace("Z", "+00:00"))
    alarms, groups = monitoring_targets(plan["run_id"])
    group = groups[0]
    alarm = alarms[0]
    ns = "MobilityDataSpace/Lab12"
    dimension = ("--dimensions", f"Name=RunId,Value={plan['run_id']}")
    deadline = monotonic() + 240
    steps = ("baseline", "duplicate", "failure", "resume")
    durations = {}
    for step in steps:
        execution = read_json(state / f"{step}-execution.json")
        begin = datetime.fromisoformat(execution["startDate"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(execution["stopDate"].replace("Z", "+00:00"))
        durations[step] = round((end - begin).total_seconds(), 3)
    while monotonic() < deadline:
        end = datetime.now(timezone.utc)
        logs = aws("logs", "filter-log-events", "--log-group-name", group, "--start-time",
                   str(int(start.timestamp() * 1000)), "--filter-pattern", '{ $.event = "incremental_control" }')
        events = [json.loads(row["message"]) for row in logs.get("events", [])]
        alarm_history = aws("cloudwatch", "describe-alarm-history", "--alarm-name", alarm, "--history-item-type",
                            "StateUpdate", "--start-date", failure_end.isoformat())
        transitions = [json.loads(row["HistoryData"])["newState"]["stateValue"]
                       for row in alarm_history.get("AlarmHistoryItems", [])]
        window = ("--start-time", start.isoformat(), "--end-time", end.isoformat(), "--period", "60")
        datapoints = {}
        for name in ("PromotionTime", "QuarantinedRecords"):
            datapoints[name] = aws("cloudwatch", "get-metric-statistics", "--namespace", ns, "--metric-name", name,
                                   *dimension, *window, "--statistics", "Maximum").get("Datapoints", [])
        for name, stat in (("ExecutionsFailed", "Sum"), ("ExecutionTime", "Maximum")):
            datapoints[name] = aws("cloudwatch", "get-metric-statistics", "--namespace", "AWS/States",
                                   "--metric-name", name, "--dimensions",
                                   f"Name=StateMachineArn,Value={resources['workflow']}", *window,
                                   "--statistics", stat).get("Datapoints", [])
        (state / "signals.json").write_bytes(dump({
            "logs": events, "alarm_history": alarm_history, "datapoints": datapoints, "durations_s": durations,
        }))
        expected = {(f"{plan['run_id']}-failure", "failed"), (f"{plan['run_id']}-resume", "published")}
        observed = {(item["request_id"], item["outcome"]) for item in events if item["operation"] == "promote"}
        if (
            "ALARM" in transitions and expected <= observed
            and any(row["Maximum"] > 0 for row in datapoints["PromotionTime"])
            and datapoints["QuarantinedRecords"] and all(row["Maximum"] == 0 for row in datapoints["QuarantinedRecords"])
            and any(row["Sum"] >= 1 for row in datapoints["ExecutionsFailed"])
            and any(row["Maximum"] > 0 for row in datapoints["ExecutionTime"])
        ):
            return {"failure_alarm_observed": True, "durations_s": durations,
                    "log_events": len(events), "metrics": sorted(datapoints)}
        sleep(12)
    raise ValueError("CloudWatch evidence is incomplete. Retry verify with the same state.")


def cleanup_inventory(plan: Json, state: Path) -> Json:
    resources = read_json(state / "resources.json")
    alarms, groups = monitoring_targets(plan["run_id"])
    return {
        "region": REGION, "scope": plan["prefix"],
        "review_in_order": [
            {"disable_eventbridge_and_wait_for_executions": [resources["bus"], resources["workflow"]]},
            {"review_observability": {"alarms": alarms, "log_groups": groups}},
            {"review_compute_and_notification_resources": {
                key: resources[key] for key in ("workflow", "controller", "job", "topic", "queue")
            }},
            {"review_iam_roles": [plan["resources"][key] for key in ("events", "workflow", "controller")] + [
                f"AWSGlueServiceRole-{plan['resources']['job']}", resources["deploy_role"],
            ]},
            {"export_state_and_review_s3_prefix": f"s3://{plan['bucket']}/{plan['prefix']}"},
        ],
        "preserve": ["Lab 11 Athena workgroup", "shared S3 bucket", "GitHub OIDC account provider"],
    }


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    plan_args = actions.add_parser("plan")
    plan_args.add_argument("--run-id", required=True)
    plan_args.add_argument("--repository", required=True)
    plan_args.add_argument("--oidc-subject-prefix")
    for key in ("silver-state", "bronze-manifest", "telemetry", "wheels", "lab11-state"):
        plan_args.add_argument(f"--{key}", required=True, type=Path)
    for action in ("provision", "verify"):
        actions.add_parser(action).add_argument("--execute", required=True, action="store_true")
    deploy_args = actions.add_parser("configure-deploy")
    deploy_args.add_argument("--oidc-subject-prefix", required=True)
    deploy_args.add_argument("--execute", required=True, action="store_true")
    actions.add_parser("cleanup-plan")
    args = parser.parse_args()
    state = args.state.resolve()
    os.umask(0o077)
    plan: Json = {}
    try:
        if args.action == "plan":
            previous = read_json(args.lab11_state / "plan.json")
            if not read_json(args.lab11_state / "summary.json").get("participants"):
                raise ValueError("Lab 11 AWS verification is required")
            plan = prepare(state, args.run_id, args.silver_state, args.bronze_manifest, args.telemetry, args.wheels,
                           lab="12")
            require_fields(previous, {"account": plan["account"], "bucket": plan["bucket"]}, "Lab 11 evidence")
            adopt_name = workgroup(previous, "publisher")["Name"]
            deploy_role_spec(plan, args.repository, args.oidc_subject_prefix)
            (state / "scope.json").write_bytes(dump({
                "workgroup": adopt_name, "repository": args.repository, "oidc_subject_prefix": args.oidc_subject_prefix,
            }))
            report = {"planned": True}
        else:
            plan = read_json(state / "plan.json")
            cloud_scope(plan)
            with (state / ".apply.lock").open("a") as lock:
                flock(lock, LOCK_EX | LOCK_NB)
                if args.action == "cleanup-plan":
                    report = cleanup_inventory(plan, state)
                    (state / "cleanup-inventory.json").write_bytes(dump(report))
                    report = {"inventory": "cleanup-inventory.json"}
                else:
                    bucket = validated_bucket(plan, {**plan, "region": REGION})
                    if args.action == "provision":
                        scope = read_json(state / "scope.json")
                        for entry in (*plan["artifacts"], plan["initial_checkpoint"]):
                            verify_bytes(entry, (state / "artifacts" / entry["source"]).read_bytes())
                        credentials = aws("configure", "export-credentials", "--format", "process")
                        monitors = monitor(plan["account"], plan["bucket"], plan["run_id"], state / "monitoring",
                                           credentials)
                        resources = provision(plan, bucket, state)
                        (state / "pipeline.json").write_bytes(dump(resources))
                        adopt(plan, scope["workgroup"], state / "adoption", credentials)
                        resources["deploy_role"] = provision_deploy_role(plan, scope["repository"],
                                                                          scope.get("oidc_subject_prefix"))
                        (state / "resources.json").write_bytes(dump({**resources, **monitors}))
                        report = {"provisioned": True, "alarms": len(monitors["alarms"])}
                    elif args.action == "configure-deploy":
                        scope_file = state / "scope.json"
                        scope = read_json(scope_file)
                        role = provision_deploy_role(plan, scope["repository"], args.oidc_subject_prefix)
                        if role != read_json(state / "resources.json")["deploy_role"]:
                            raise ValueError("OIDC role differs from the approved inventory")
                        scope["oidc_subject_prefix"] = args.oidc_subject_prefix
                        scope_file.write_bytes(dump(scope))
                        report = {"deploy_trust_configured": True}
                    else:
                        resources = read_json(state / "resources.json")
                        report = publication_checks(plan, resources, bucket, state)
                        verify_quality(read_json(state / "final-checkpoint.json"))
                        report.update(observability_signals(plan, resources, state))
                        (state / "summary.json").write_bytes(dump(report))
        print(json.dumps({"action": args.action, **report}, sort_keys=True), flush=True)
        return 0
    except (AwsError, KeyError, OSError, SubprocessError, TypeError, ValueError) as error:
        message = str(error)
        if plan.get("account"):
            message = message.replace(plan["account"], "[account]")
        print(json.dumps({"action": args.action, "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
