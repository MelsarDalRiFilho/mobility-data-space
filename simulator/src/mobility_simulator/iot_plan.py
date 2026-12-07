"""Render the versioned Lab 03 IoT inventory and certificate policies."""

from argparse import ArgumentParser
import json
from pathlib import Path
from random import Random
import re
from typing import Any

from .config import load_config
from .contracts import Contracts
from .vehicles import build_fleet

SIMULATION = Path(__file__).resolve().parents[2] / "config" / "lab03.json"
REGION = "us-east-2"
PUBLISH_FAMILIES = ("telemetry", "events", "battery", "diagnostics")


def policy_statement(
    action: str, prefix: str, resource_type: str, names: list[str], *, attached: bool = False
) -> dict[str, Any]:
    statement = {
        "Effect": "Allow",
        "Action": f"iot:{action}",
        "Resource": [f"{prefix}:{resource_type}/{name}" for name in names],
    }
    if attached:
        statement["Condition"] = {"Bool": {"iot:Connection.Thing.IsAttached": "true"}}
    return statement


def make_plan(account: str, run_id: str) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9]{12}", account):
        raise ValueError("Expected a 12-digit AWS account ID.")
    if not re.fullmatch(r"[a-z0-9]{6,16}", run_id):
        raise ValueError("Run ID must contain 6 to 16 lowercase letters or digits.")

    root = f"mobility-lab03-{run_id}"
    arn = f"arn:aws:iot:{REGION}:{account}"
    config = load_config(SIMULATION, Contracts())
    fleet = build_fleet(config, Random(config.seed))
    if len(fleet) != 2 or len({vehicle.operator_id for vehicle in fleet}) != 2:
        raise ValueError("Lab 03 requires exactly two vehicles from separate operators.")
    vehicles = []
    observed = []
    for index, vehicle in enumerate(fleet):
        client_id = f"{root}-v{index + 1}"
        base = f"mobility/v1/{vehicle.operator_id}/{vehicle.id}"
        observed.extend([f"{base}/telemetry", f"{base}/events"])
        publish = [f"{base}/{family}" for family in PUBLISH_FAMILIES]
        statements = [policy_statement("Connect", arn, "client", [client_id], attached=True)]
        shadow = f"$aws/things/{client_id}/shadow/name/lab03" if index == 0 else None
        if shadow:
            requests = [f"{shadow}/update", f"{shadow}/get"]
            responses = [f"{topic}/{status}" for topic in requests for status in ("accepted", "rejected")]
            publish.extend(requests)
            statements.extend([
                policy_statement("Subscribe", arn, "topicfilter", responses),
                policy_statement("Receive", arn, "topic", responses),
            ])
        statements.append(policy_statement("Publish", arn, "topic", publish))
        vehicles.append({
            "client_id": client_id,
            "thing_name": client_id,
            "operator_id": vehicle.operator_id,
            "vehicle_id": vehicle.id,
            "policy_name": client_id,
            "policy": {"Version": "2012-10-17", "Statement": statements},
            "shadow_prefix": shadow,
        })

    observer = f"{root}-observer"
    return {
        "version": 1,
        "account": account,
        "region": REGION,
        "run_id": run_id,
        "group_name": f"{root}-vehicles",
        "vehicles": vehicles,
        "observer": {
            "client_id": observer,
            "policy_name": observer,
            "topics": observed,
            "policy": {"Version": "2012-10-17", "Statement": [
                policy_statement("Connect", arn, "client", [observer]),
                policy_statement("Subscribe", arn, "topicfilter", observed),
                policy_statement("Receive", arn, "topic", observed),
            ]},
        },
    }


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--account", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(make_plan(args.account, args.run_id), indent=2))
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
