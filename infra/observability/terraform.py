"""Plan and apply only the intended Terraform changes for Lab 12."""

from argparse import ArgumentParser
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from pipelines.bronze.bronze_data import Json, dump
from pipelines.bronze.lab05 import AwsError, REGION, aws

ROOT = Path(__file__).resolve().parents[1] / "terraform"
PHASES = ("failures", "latency", "quarantine")


def monitoring_targets(run_id: str) -> tuple[list[str], list[str]]:
    name = f"mobility-lab12-{run_id}"
    return (
        [f"{name}-{phase}" for phase in PHASES],
        [f"/aws/lambda/{name}-controller", f"/aws-glue/lab12/{run_id}/error", f"/aws-glue/lab12/{run_id}/output"],
    )


def check_changes(plan: Json, stack: str) -> None:
    for item in plan.get("resource_changes", []):
        change = item["change"]
        actions = change["actions"]
        if (
            stack == "athena" and item["address"] == "aws_athena_workgroup.publisher"
            and actions == ["no-op"] and not change.get("importing")
        ):
            continue
        if (
            stack == "monitoring"
            and item["address"].startswith(("aws_cloudwatch_log_group.pipeline[",
                                            "aws_cloudwatch_metric_alarm.pipeline["))
            and actions in (["no-op"], ["create"], ["update"])
            and not change.get("importing")
        ):
            continue
        raise ValueError(f"Unexpected Terraform action {actions} for {item['address']}")


class Terraform:
    def __init__(self, stack: str, state: Path, credentials: dict[str, str] | None = None) -> None:
        self.stack = stack
        self.state = state.resolve()
        self.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.executable = os.getenv("LAB12_TERRAFORM", "terraform")
        self.env = {**os.environ, "TF_IN_AUTOMATION": "1", "TF_DATA_DIR": str(self.state / ".terraform")}
        if credentials is not None:
            self.env.pop("AWS_PROFILE", None)
            self.env.pop("AWS_DEFAULT_PROFILE", None)
            self.env.update({
                "AWS_ACCESS_KEY_ID": credentials["AccessKeyId"],
                "AWS_SECRET_ACCESS_KEY": credentials["SecretAccessKey"],
                "AWS_SESSION_TOKEN": credentials["SessionToken"],
            })

    def command(self, *arguments: str, acceptable: tuple[int, ...] = (0,)) -> str:
        result = subprocess.run([self.executable, f"-chdir={ROOT / self.stack}", *arguments],
                                env=self.env, capture_output=True, text=True, timeout=240)
        if result.returncode not in acceptable:
            raise ValueError(f"Terraform {self.stack} {arguments[0]}: {result.stderr.strip() or result.stdout.strip()}")
        return result.stdout

    def variables(self, values: Json) -> Path:
        path = self.state / "stack.tfvars.json"
        path.write_bytes(dump(values))
        return path

    def plan(self, variables: Path, *args: str) -> Path:
        path = self.state / "checked.tfplan"
        report = self.command("plan", "-input=false", "-no-color", "-lock-timeout=30s", "-detailed-exitcode",
                              f"-var-file={variables}", f"-out={path}", *args, acceptable=(0, 2))
        (self.state / "plan.txt").write_text(report)
        payload = json.loads(self.command("show", "-json", str(path)))
        check_changes(payload, self.stack)
        changes = {item["address"]: item["change"]["actions"] for item in payload.get("resource_changes", [])}
        (self.state / "actions.json").write_bytes(dump(changes))
        return path


def monitor(account: str, bucket: str, run_id: str, state: Path, credentials: dict[str, str] | None) -> Json:
    if (
        not re.fullmatch(r"[a-z0-9]{6,16}", run_id)
        or not re.fullmatch(r"[0-9]{12}", account)
        or not re.fullmatch(r"mobility-data-space-lab-us-east-2-[a-f0-9]{8}", bucket)
    ):
        raise ValueError("Invalid Lab 12 monitor scope")
    s3 = ("--bucket", bucket, "--expected-bucket-owner", account)
    key = f"lab-tests/12/{run_id}/terraform/monitoring.tfstate"
    alarms, groups = monitoring_targets(run_id)
    exists = aws("s3api", "list-objects-v2", *s3, "--prefix", key, credentials=credentials)
    if not any(item["Key"] == key for item in exists.get("Contents", [])):
        current = aws("cloudwatch", "describe-alarms", "--alarm-names", *alarms, credentials=credentials)
        if current.get("MetricAlarms") or current.get("CompositeAlarms"):
            raise ValueError("Alarm exists outside the expected Terraform state")
        for name in groups:
            current_logs = aws("logs", "describe-log-groups", "--log-group-name-prefix", name, credentials=credentials)
            if any(group["logGroupName"] == name for group in current_logs.get("logGroups", [])):
                raise ValueError("Log group exists outside the expected Terraform state")
    terraform = Terraform("monitoring", state, credentials)
    terraform.command("init", "-input=false", "-no-color", "-lockfile=readonly", f"-backend-config=bucket={bucket}",
                      f"-backend-config=key={key}", f"-backend-config=region={REGION}")
    variables = terraform.variables({"account": account, "run_id": run_id})
    checked = terraform.plan(variables)
    result = terraform.command("apply", "-input=false", "-no-color", "-lock-timeout=30s", str(checked))
    (terraform.state / "apply.txt").write_text(result)
    # Keep a private backup separate from the active backend.
    (terraform.state / "state-backup.json").write_text(terraform.command("state", "pull"))
    return {"alarms": alarms, "log_groups": groups}


def adopt(plan: Json, workgroup: str, state: Path, credentials: dict[str, str]) -> None:
    before = aws("athena", "get-work-group", "--work-group", workgroup)["WorkGroup"]
    if not workgroup.startswith("mobility-lab11-") or not workgroup.endswith("-publisher"):
        raise ValueError("Expected a Lab 11 publisher workgroup")
    config = before["Configuration"]
    tags = aws("athena", "list-tags-for-resource", "--resource-arn",
               f"arn:aws:athena:{REGION}:{plan['account']}:workgroup/{workgroup}")["Tags"]
    terraform = Terraform("athena", state, credentials)
    terraform.command("init", "-input=false", "-no-color", "-lockfile=readonly")
    variables = terraform.variables({
        "account": plan["account"], "name": workgroup, "description": before["Description"],
        "output_location": config["ResultConfiguration"]["OutputLocation"],
        "scan_cutoff": config["BytesScannedCutoffPerQuery"], "tags": {tag["Key"]: tag["Value"] for tag in tags},
    })
    local_state = state.resolve() / "athena.tfstate"
    if not local_state.exists():
        terraform.command("import", "-input=false", "-no-color", f"-state={local_state}",
                          f"-var-file={variables}", "aws_athena_workgroup.publisher", workgroup)
    terraform.plan(variables, f"-state={local_state}")
    after = aws("athena", "get-work-group", "--work-group", workgroup)["WorkGroup"]
    if before != after:
        raise ValueError("Athena workgroup changed during adoption")
    (state / "workgroup.json").write_bytes(dump(after))


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--execute", action="store_true", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if not re.fullmatch(r"[0-9]{12}", args.account) or not re.fullmatch(r"[a-z0-9]{6,16}", args.run_id):
            raise ValueError("Configure the expected AWS account and Lab 12 run ID")
        credentials = {key: os.environ[env] for key, env in (
            ("AccessKeyId", "AWS_ACCESS_KEY_ID"), ("SecretAccessKey", "AWS_SECRET_ACCESS_KEY"),
            ("SessionToken", "AWS_SESSION_TOKEN"),
        )}
        identity = aws("sts", "get-caller-identity", credentials=credentials)
        role = f"arn:aws:sts::{args.account}:assumed-role/mobility-lab12-{args.run_id}-deploy/"
        if identity["Account"] != args.account or not identity["Arn"].startswith(role):
            raise ValueError("STS identity does not match the intended deploy role")
        result = monitor(args.account, args.bucket, args.run_id, args.state, credentials)
        print(json.dumps({"action": "deploy", "alarms": len(result["alarms"])}), flush=True)
        return 0
    except (AwsError, KeyError, OSError, subprocess.SubprocessError, ValueError) as error:
        message = str(error).replace(args.account, "[account]") if args.account else str(error)
        print(json.dumps({"action": "deploy", "error": message}), file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
