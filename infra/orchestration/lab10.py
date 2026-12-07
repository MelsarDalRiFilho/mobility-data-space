"""Plan, provision and verify Lab 10 with the AWS CLI."""

from argparse import ArgumentParser
import json
from pathlib import Path
from subprocess import SubprocessError
import sys

from infra.orchestration.lab10_plan import prepare
from infra.orchestration.resources import provision
from infra.orchestration.verification import publication_checks
from pipelines.bronze.bronze_data import dump, read_json, sha256, verify_bytes
from pipelines.bronze.lab05 import REGION, AwsError, validated_bucket


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    plan_parser = actions.add_parser("plan")
    plan_parser.add_argument("--run-id", required=True)
    for name in ("silver-state", "bronze-manifest", "telemetry", "wheels"):
        plan_parser.add_argument("--" + name, required=True, type=Path)
    for name in ("provision", "orchestrate", "stream"):
        actions.add_parser(name).add_argument("--execute", required=True, action="store_true")
    args = parser.parse_args()
    plan = {}
    try:
        if args.action == "plan":
            plan = prepare(args.state, args.run_id, args.silver_state, args.bronze_manifest, args.telemetry, args.wheels)
            result = {"planned": True, "dates": plan["days"]}
        else:
            plan = read_json(args.state / "plan.json")
            for entry in (*plan["artifacts"], plan["initial_checkpoint"]):
                verify_bytes(entry, (args.state / "artifacts" / entry["source"]).read_bytes())
            endpoint = {key: plan[key] for key in ("account", "bucket")}
            bucket = validated_bucket(endpoint, {**endpoint, "region": REGION})
            if args.action == "provision":
                resources = provision(plan, bucket, args.state)
                (args.state / "resources.json").write_bytes(dump(resources))
                result = {"provisioned": True}
            elif args.action == "orchestrate":
                result = publication_checks(plan, read_json(args.state / "resources.json"), bucket, args.state)
                (args.state / "orchestration-summary.json").write_bytes(dump(result))
            else:
                from infra.orchestration.streaming import compare

                replay = (args.state / "replay.ndjson").read_bytes()
                if sha256(replay) != plan["replay_sha256"]:
                    raise ValueError("Streaming replay differs from the approved plan")
                result = compare(plan, bucket, args.state, replay)
                (args.state / "streaming-summary.json").write_bytes(dump(result))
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
