"""Build the Lab 04 deployment plan from the verified Lab 03 inventory."""

import re
from typing import Any

from .iot_plan import REGION, make_plan

BRONZE = "bronze/telemetry/"
FIREHOSE_ERRORS = "errors/firehose/lab04/"
IOT_ERRORS = "errors/iot/lab04/"
LOG_STREAM = "DestinationDelivery"
BUFFER_SECONDS = 60


def allow(actions: str | list[str], resource: str | list[str]) -> dict[str, Any]:
    return {"Effect": "Allow", "Action": actions, "Resource": resource}


def policy(*statements: dict[str, Any]) -> dict[str, Any]:
    return {"Version": "2012-10-17", "Statement": list(statements)}


def trust(service: str, account: str, arn: str) -> dict[str, Any]:
    return policy({
        "Effect": "Allow",
        "Principal": {"Service": f"{service}.amazonaws.com"},
        "Action": "sts:AssumeRole",
        "Condition": {
            "StringEquals": {"aws:SourceAccount": account},
            "ArnEquals": {"aws:SourceArn": arn},
        },
    })


def build_plan(source: dict[str, Any], bucket: str, run_id: str) -> dict[str, Any]:
    account = source["account"]
    if source != make_plan(account, source["run_id"]):
        raise ValueError("Lab 03 inventory differs from its versioned plan.")
    if not re.fullmatch(r"mobility-data-space-lab-us-east-2-[a-z0-9]{6,20}", bucket):
        raise ValueError("Expected the Lab 01 bucket name in us-east-2.")
    if not re.fullmatch(r"[a-z0-9]{6,16}", run_id):
        raise ValueError("Lab 04 run ID must contain 6 to 16 lowercase letters or digits.")

    stream = f"mobility-lab04-{run_id}"
    rule = f"mobility_lab04_{run_id}"
    stream_arn = f"arn:aws:firehose:{REGION}:{account}:deliverystream/{stream}"
    rule_arn = f"arn:aws:iot:{REGION}:{account}:rule/{rule}"
    log_group = f"/aws/kinesisfirehose/{stream}"
    log_arn = f"arn:aws:logs:{REGION}:{account}:log-group:{log_group}:log-stream:{LOG_STREAM}"
    bucket_arn = f"arn:aws:s3:::{bucket}"
    iot_role = f"{stream}-iot"
    firehose_role = f"{stream}-delivery"
    role_base = f"arn:aws:iam::{account}:role/"
    topics = [topic for topic in source["observer"]["topics"] if topic.endswith("/telemetry")]
    allowed_topics = " OR ".join(f"topic() = '{topic}'" for topic in topics)
    arrival = "arrival_date=!{timestamp:yyyy-MM-dd}/hour=!{timestamp:HH}/"

    return {
        "version": 1,
        "account": account,
        "region": REGION,
        "bucket": bucket,
        "stream": stream,
        "stream_arn": stream_arn,
        "rule": rule,
        "rule_arn": rule_arn,
        "log_group": log_group,
        "source_run_id": source["run_id"],
        "roles": {
            firehose_role: {
                "trust": policy({
                    "Effect": "Allow",
                    "Principal": {"Service": "firehose.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                    "Condition": {"StringEquals": {"sts:ExternalId": account}},
                }),
                "policy": policy(
                    allow(["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"], bucket_arn),
                    allow(
                        ["s3:AbortMultipartUpload", "s3:GetObject", "s3:PutObject"],
                        [f"{bucket_arn}/{prefix}*" for prefix in (BRONZE, FIREHOSE_ERRORS)],
                    ),
                    allow("logs:PutLogEvents", log_arn),
                ),
            },
            iot_role: {
                "trust": trust("iot", account, rule_arn),
                "policy": policy(
                    allow("firehose:PutRecord", stream_arn),
                    allow("s3:PutObject", f"{bucket_arn}/{IOT_ERRORS}{rule}/*"),
                ),
            },
        },
        "destination": {
            "RoleARN": f"{role_base}{firehose_role}",
            "BucketARN": bucket_arn,
            "Prefix": f"{BRONZE}{arrival}",
            "ErrorOutputPrefix": f"{FIREHOSE_ERRORS}!{{firehose:error-output-type}}/{arrival}",
            "BufferingHints": {"SizeInMBs": 1, "IntervalInSeconds": BUFFER_SECONDS},
            "CompressionFormat": "GZIP",
            "CloudWatchLoggingOptions": {
                "Enabled": True,
                "LogGroupName": log_group,
                "LogStreamName": LOG_STREAM,
            },
        },
        "topic_rule": {
            "awsIotSqlVersion": "2016-03-23",
            "ruleDisabled": True,
            "sql": (
                "SELECT decode(encode(*, 'base64'), 'base64') AS payload, "
                "topic() AS mqtt_topic, topic(3) AS topic_operator_id, "
                "topic(4) AS topic_vehicle_id, timestamp() AS ingestion_time "
                f"FROM 'mobility/v1/+/+/telemetry' WHERE {allowed_topics}"
            ),
            "actions": [{
                "firehose": {
                    "deliveryStreamName": stream,
                    "roleArn": f"{role_base}{iot_role}",
                    "separator": "\n",
                    "batchMode": False,
                },
            }],
            "errorAction": {
                "s3": {
                    "bucketName": bucket,
                    "key": f"{IOT_ERRORS}{rule}/${{newuuid()}}.json",
                    "roleArn": f"{role_base}{iot_role}",
                },
            },
        },
    }
