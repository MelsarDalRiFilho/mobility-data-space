#!/usr/bin/env python3
"""Simulate AWS responses for LAB 01 without making network requests."""

import json
import os
from pathlib import Path
import sys


def main() -> int:
    args = sys.argv[1:]
    state = Path(os.environ["LAB01_TEST_STATE"])
    scenario = os.environ["LAB01_TEST_SCENARIO"]
    with (state / "calls.jsonl").open("a") as log:
        print(json.dumps({"args": args, "attempts": os.environ.get("AWS_MAX_ATTEMPTS")}), file=log)

    if args[:2] == ["configure", "list-profiles"]:
        if scenario != "missing_profile":
            print("mobility-lab")
        return 0
    if args[:3] == ["configure", "get", "region"]:
        print(os.environ["AWS_REGION"])
        return 0

    if "sts" in args:
        account = "999999999999" if scenario == "wrong_account" else "111111111111"
        principal = "root" if scenario == "root" else "role/lab-operator"
        print(f"{account}\tarn:aws:iam::{account}:{principal}")
        return 0

    command = args[args.index("s3api") + 1]
    created = state / "created"
    bucket = os.environ["MOBILITY_DATA_LAKE_BUCKET"]
    if command == "list-buckets":
        buckets = [{"Name": bucket}] if scenario == "existing_owned" else []
        print(json.dumps({"Buckets": buckets}))
    elif command == "head-bucket":
        if scenario == "head_denied":
            print("An error occurred (403) when calling the HeadBucket operation: Forbidden", file=sys.stderr)
            return 254
        if not created.exists() and scenario != "existing_unlisted":
            print("An error occurred (404) when calling the HeadBucket operation: Not Found", file=sys.stderr)
            return 254
        print("us-west-2" if scenario == "wrong_region" else os.environ["AWS_REGION"])
    elif command == "create-bucket":
        created.touch()
        if scenario == "uncertain_create":
            print("CreateBucket did not return a response.", file=sys.stderr)
            return 255
    elif command == "put-bucket-encryption" and scenario == "encryption_denied":
        print("AccessDenied", file=sys.stderr)
        return 254
    elif command == "put-bucket-tagging":
        (state / "tags.json").write_text(args[args.index("--tagging") + 1])
    elif command == "get-public-access-block":
        print(json.dumps({"PublicAccessBlockConfiguration": {
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": scenario != "public_access_mismatch",
        }}))
    elif command == "get-bucket-encryption":
        print(json.dumps({"ServerSideEncryptionConfiguration": {"Rules": [
            {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}
        ]}}))
    elif command == "get-bucket-ownership-controls":
        print(json.dumps({"OwnershipControls": {"Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]}}))
    elif command == "get-bucket-tagging":
        print((state / "tags.json").read_text())
    elif command == "put-object":
        body = Path(args[args.index("--body") + 1]).read_bytes()
        (state / "object").write_bytes(body)
        print(json.dumps({"ServerSideEncryption": "AES256"}))
    elif command == "get-object":
        body = b"changed\n" if scenario == "body_mismatch" else (state / "object").read_bytes()
        Path(args[-1]).write_bytes(body)
        print(json.dumps({"ServerSideEncryption": "AES256"}))
    elif command not in {"put-public-access-block", "put-bucket-encryption"}:
        print(f"Unexpected AWS operation: {command}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
