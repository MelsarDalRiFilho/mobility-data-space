#!/usr/bin/env python3
"""Return local AWS CLI responses for the Lab 03 provisioning tests."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


args = sys.argv[1:]
scenario = os.environ["LAB03_TEST_SCENARIO"]
account = "123456789012"
root_arn = f"arn:aws:iot:us-east-2:{account}:cert/"


def option(name):
    return args[args.index(name) + 1]


if args == ["--version"]:
    print("aws-cli/2.43.3")
    sys.exit()
if args[:3] == ["configure", "get", "region"]:
    print("us-east-2")
    sys.exit()
if args[:2] == ["configure", "list-profiles"]:
    print("mobility-lab")
    sys.exit()
if "sts" in args:
    if scenario == "wrong_account":
        account = "000000000000"
    print(f"{account}\tarn:aws:sts::{account}:assumed-role/lab/testing")
    sys.exit()

operation = args[args.index("iot") + 1]
with Path(os.environ["LAB03_TEST_CALLS"]).open("a") as log:
    log.write(f"{operation} {os.environ['AWS_MAX_ATTEMPTS']}\n")

if operation in {"describe-thing-group", "describe-thing", "get-policy"}:
    if scenario == "existing":
        print("{}")
        sys.exit()
    error = "AccessDeniedException" if scenario == "denied" else "ResourceNotFoundException"
    sys.exit(f"An error occurred ({error}) when calling the {operation} operation")

state = Path(".certificates/lab03/testrun")
if operation == "create-certificate-from-csr":
    if scenario == "uncertain_certificate":
        sys.exit("Connection closed before a response was received")
    csr = Path(option("--certificate-signing-request").removeprefix("file://"))
    assert "--no-set-as-active" in args
    cert = subprocess.run(
        ["openssl", "x509", "-req", "-in", str(csr), "-signkey", str(csr.with_name("private.key"))],
        check=True, capture_output=True, text=True,
    ).stdout
    cert_id = hashlib.sha256(csr.read_bytes()).hexdigest()
    print(json.dumps({"certificateArn": root_arn + cert_id, "certificateId": cert_id, "certificatePem": cert}))
elif operation == "attach-thing-principal":
    assert option("--thing-principal-type") == "EXCLUSIVE_THING"
elif operation == "describe-certificate":
    print('{"certificateDescription":{"status":"ACTIVE"}}')
elif operation == "list-thing-principals-v2":
    details = json.loads((state / option("--thing-name") / "certificate-created.json").read_text())
    print(json.dumps({
        "thingPrincipalObjects": [{"principal": details["certificateArn"], "thingPrincipalType": "EXCLUSIVE_THING"}]
    }))
elif operation == "list-attached-policies":
    for path in state.glob("*/certificate-created.json"):
        if json.loads(path.read_text())["certificateArn"] == option("--target"):
            print(json.dumps({"policies": [{"policyName": path.parent.name}]}))
            break
elif operation == "list-things-in-thing-group":
    print(json.dumps({"things": sorted(path.parent.name for path in state.glob("*/thing.json"))}))
elif operation == "describe-endpoint":
    print("example-ats.iot.us-east-2.amazonaws.com")
elif operation in {
    "create-thing-group", "create-thing", "create-policy", "add-thing-to-thing-group",
    "attach-policy", "update-certificate",
}:
    print("{}")
else:
    sys.exit(f"Unexpected AWS operation: {operation}")
