"""Provision dedicated Lab 10 services using AWS CLI APIs."""

from base64 import b64encode
from hashlib import sha256
import json
from pathlib import Path
from time import sleep
from tempfile import TemporaryDirectory

from infra.glue.lab06 import json_write, optional, require_fields
from infra.glue.lab08 import ensure_role, provision as provision_glue
from infra.orchestration.lab10_plan import POLICY_NAME
from pipelines.bronze.bronze_data import Json
from pipelines.bronze.lab05 import REGION, AwsError, Bucket, aws

TAGS = {"project": "mobility-data-space", "environment": "lab", "lab": "10"}


def tags(plan: Json) -> dict[str, str]:
    return {**TAGS, "lab": plan.get("lab", "10")}


def arn(plan: Json, service: str, resource: str) -> str:
    return f"arn:aws:{service}:{REGION}:{plan['account']}:{resource}"


def allow(action: str | list[str], resource: str | list[str], **extra: Json) -> Json:
    return {"Effect": "Allow", "Action": action, "Resource": resource, **extra}


def role_spec(plan: Json, name: str, service: str, source: str | list[str], statements: list[Json]) -> Json:
    role = ("AWSGlueServiceRole-" if service == "glue" else "") + name
    arn_condition = "ArnLikeIfExists" if isinstance(source, list) and any("*" in item for item in source) else "ArnEqualsIfExists"
    return {
        "role": role, "role_arn": f"arn:aws:iam::{plan['account']}:role/{role}",
        "tags": {**tags(plan), "run-id": plan["run_id"]},
        "trust": {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Service": service + ".amazonaws.com"}, "Action": "sts:AssumeRole",
            "Condition": {"StringEqualsIfExists": {"aws:SourceAccount": plan["account"]},
                          arn_condition: {"aws:SourceArn": source}},
        }]},
        "policy": {"Version": "2012-10-17", "Statement": statements},
    }


def role(plan: Json, name: str, service: str, source: str | list[str], statements: list[Json]) -> str:
    spec = role_spec(plan, name, service, source, statements)
    ensure_role(spec, POLICY_NAME)
    return spec["role_arn"]


def logs(plan: Json, prefix: str) -> list[Json]:
    base = arn(plan, "logs", "log-group:" + prefix)
    return [
        allow("logs:CreateLogGroup", [base, base + ":*"]),
        allow(["logs:CreateLogStream", "logs:PutLogEvents"], base + ":log-stream:*"),
    ]


def bucket_resource(plan: Json, key: str = "") -> str:
    bucket = f"arn:aws:s3:::{plan['bucket']}"
    return bucket + "/" + plan["prefix"] + key if key else bucket


def wait_lambda(name: str) -> None:
    aws("lambda", "wait", "function-active-v2", "--function-name", name)


def function(
    plan: Json, state: Path, purpose: str, handler: str, statements: list[Json], stream: str | None = None,
) -> str:
    name = plan["resources"][purpose]
    function_arn = arn(plan, "lambda", "function:" + name)
    statements = [*statements, *logs(plan, "/aws/lambda/" + name)]
    source = [function_arn, stream, arn(plan, "lambda", "event-source-mapping:*")] if stream else function_arn
    if stream:
        existing = optional("iam", "get-role", "--role-name", name, missing="NoSuchEntity")
        old = role_spec(plan, name, "lambda", function_arn, statements)
        expected = role_spec(plan, name, "lambda", source, statements)
        if existing and existing["Role"]["AssumeRolePolicyDocument"] == old["trust"]:
            existing_tags = {tag["Key"]: tag["Value"] for tag in existing["Role"].get("Tags", [])}
            if existing_tags != old["tags"]:
                raise ValueError("Unexpected tags on existing Kinesis reader role")
            json_write("iam", "update-assume-role-policy", {
                "RoleName": name, "PolicyDocument": json.dumps(expected["trust"]),
            })
    role_arn = role(plan, name, "lambda", source, statements)
    artifact = state / "artifacts/lambda.zip"
    variables = {"LAB_BUCKET": plan["bucket"], "LAB_PREFIX": plan["prefix"], "LAB_ACCOUNT": plan["account"]}
    if plan.get("lab") == "12":
        variables["LAB_OBSERVABILITY"] = plan["run_id"]
    config = {
        "FunctionName": name, "Role": role_arn, "Runtime": "python3.12",
        "Handler": "pipelines.incremental.control." + handler, "MemorySize": 256, "Timeout": 30,
        "Environment": {"Variables": variables},
    }
    args = ("--function-name", name)
    existing = optional("lambda", "get-function", *args, missing="ResourceNotFoundException")
    if not existing:
        for iteration in range(5):
            try:
                aws("lambda", "create-function", "--cli-input-json", json.dumps({
                    **config, "Tags": {**tags(plan), "run-id": plan["run_id"]},
                }), "--zip-file", "fileb://" + str(artifact), write=True)
                break
            except AwsError as error:
                if "cannot be assumed" not in str(error).lower() or iteration == 4:
                    raise
                sleep(4 * (iteration + 1))
        wait_lambda(name)
        existing = aws("lambda", "get-function", *args)
    digest = b64encode(sha256(artifact.read_bytes()).digest()).decode()
    require_fields(existing["Configuration"], {**config, "CodeSha256": digest, "State": "Active"}, name)
    return function_arn


def glue(plan: Json, bucket: Bucket, state: Path) -> Json:
    name = plan["resources"]["job"]
    base = bucket_resource(plan)
    prefix = plan["prefix"]
    parent = prefix.rstrip("/").rsplit("/", 1)[0]
    log_prefix = f"/aws-glue/lab{plan.get('lab', '10')}/{plan['run_id']}"
    statements = [
        allow("s3:GetBucketLocation", base),
        allow("s3:ListBucket", base, Condition={"StringLikeIfExists": {"s3:prefix": [
            "", "lab-tests", "lab-tests/", "lab-tests_$folder$", parent, f"{parent}/",
            f"{parent}_$folder$", prefix.rstrip("/"), prefix.rstrip("/") + "_$folder$", prefix + "*",
        ]}}),
        allow("s3:GetObject", [bucket_resource(plan, "*"), base + "/lab-tests_$folder$", f"{base}/{parent}_$folder$"]),
        allow(["s3:PutObject", "s3:AbortMultipartUpload"], [bucket_resource(plan, "attempts/*"),
                                                          bucket_resource(plan, "tmp/*")]),
        allow("s3:DeleteObject", [bucket_resource(plan, "attempts/*/_temporary/*"),
                                 bucket_resource(plan, "tmp/*/_temporary/*")]),
        *logs(plan, log_prefix + "/error"), *logs(plan, log_prefix + "/output"),
    ]
    spec = role_spec(plan, name, "glue", arn(plan, "glue", "job/" + name), statements)
    uri = f"s3://{plan['bucket']}/{prefix}"
    params = {
        "--bucket": plan["bucket"], "--account": plan["account"], "--prefix": prefix,
        "--extra-py-files": uri + "scripts/job.zip", "--additional-python-modules": uri + "scripts/requirements.gluewheels.zip",
        "--python-modules-installer-option": "--no-index", "--job-language": "python",
        "--job-bookmark-option": "job-bookmark-disable", "--custom-logGroup-prefix": log_prefix,
        "--enable-s3-parquet-optimized-committer": "true", "--TempDir": uri + "tmp/",
    }
    spec["job"] = {
        "Name": name, "Role": spec["role_arn"], "GlueVersion": "5.0", "WorkerType": "G.1X",
        "NumberOfWorkers": 2, "MaxRetries": 0, "Timeout": 5, "ExecutionClass": "STANDARD",
        "JobRunQueuingEnabled": False, "ExecutionProperty": {"MaxConcurrentRuns": 1},
        "Command": {"Name": "glueetl", "ScriptLocation": uri + "scripts/job.py"},
        "NonOverridableArguments": params, "Tags": spec["tags"],
    }
    spec["artifacts"] = {item["source"]: item for item in plan["artifacts"] if item["key"].startswith(prefix + "scripts/")}
    # Lambda code is introduced by Lambda's code upload.
    files = {name: state / "artifacts" / name for name in spec["artifacts"] if name != "lambda.zip"}
    return provision_glue(spec, bucket, files, POLICY_NAME)


def notifications(plan: Json) -> tuple[str, str]:
    name = plan["resources"]["notices"]
    resource_tags = tags(plan)
    topic_tags = [{"Key": key, "Value": value} for key, value in resource_tags.items()]
    topic = json_write("sns", "create-topic", {"Name": name, "Tags": topic_tags})["TopicArn"]
    if topic != arn(plan, "sns", name):
        raise ValueError("Unexpected SNS topic")
    queue = json_write("sqs", "create-queue", {
        "QueueName": name, "Attributes": {"SqsManagedSseEnabled": "true", "ReceiveMessageWaitTimeSeconds": "10"},
        "tags": resource_tags,
    })["QueueUrl"]
    current = aws("sqs", "get-queue-attributes", "--queue-url", queue, "--attribute-names", "All")["Attributes"]
    queue_arn = arn(plan, "sqs", name)
    require_fields(current, {"QueueArn": queue_arn, "SqsManagedSseEnabled": "true"}, name)
    if aws("sqs", "list-queue-tags", "--queue-url", queue).get("Tags") != resource_tags:
        raise ValueError("Unexpected tags on notification queue")
    policy = {"Version": "2012-10-17", "Statement": [allow(
        "sqs:SendMessage", queue_arn, Principal={"Service": "sns.amazonaws.com"},
        Condition={"ArnEquals": {"aws:SourceArn": topic}, "StringEquals": {"aws:SourceAccount": plan["account"]}},
    )]}
    if "Policy" in current and json.loads(current["Policy"]) != policy:
        raise ValueError("Unexpected policy on notification queue")
    if "Policy" not in current:
        json_write("sqs", "set-queue-attributes", {"QueueUrl": queue, "Attributes": {"Policy": json.dumps(policy)}})
    json_write("sns", "subscribe", {"TopicArn": topic, "Protocol": "sqs", "Endpoint": queue_arn, "ReturnSubscriptionArn": True})
    return topic, queue


def workflow(plan: Json, controller: str, topic: str) -> str:
    name = plan["resources"]["workflow"]
    workflow_arn = arn(plan, "states", "stateMachine:" + name)
    job = plan["resources"]["job"]
    job_arn = arn(plan, "glue", "job/" + job)
    role_arn = role(plan, name, "states", workflow_arn, [
        allow("lambda:InvokeFunction", controller),
        allow(["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"], job_arn),
        allow("sns:Publish", topic),
    ])
    definition = Path(__file__).with_name("workflow.json").read_text()
    for key, value in {"controller": controller, "job": job, "topic": topic}.items():
        definition = definition.replace("${" + key + "}", value)
    existing = optional("stepfunctions", "describe-state-machine", "--state-machine-arn", workflow_arn,
                        missing="StateMachineDoesNotExist")
    if not existing:
        json_write("stepfunctions", "create-state-machine", {
            "name": name, "definition": definition, "roleArn": role_arn,
            "type": "STANDARD", "tags": [{"key": key, "value": value} for key, value in tags(plan).items()],
        })
        existing = aws("stepfunctions", "describe-state-machine", "--state-machine-arn", workflow_arn)
    require_fields(existing, {"roleArn": role_arn, "type": "STANDARD", "status": "ACTIVE"}, name)
    if json.loads(existing["definition"]) != json.loads(definition):
        raise ValueError("Existing Step Functions workflow differs from the plan")
    return workflow_arn


def events(plan: Json, workflow_arn: str) -> str:
    name = plan["resources"]["events"]
    existing = optional("events", "describe-event-bus", "--name", name, missing="ResourceNotFoundException")
    if not existing:
        json_write("events", "create-event-bus", {
            "Name": name, "Tags": [{"Key": key, "Value": value} for key, value in tags(plan).items()],
        })
    rule_arn = arn(plan, "events", "rule/" + name + "/" + name)
    target_role = role(plan, name, "events", rule_arn, [allow("states:StartExecution", workflow_arn)])
    pattern = {"source": ["mobility.lab10"], "detail-type": ["manifest.ready"], "detail": {"run_id": [plan["run_id"]]}}
    rule = optional("events", "describe-rule", "--name", name, "--event-bus-name", name,
                    missing="ResourceNotFoundException")
    if not rule:
        json_write("events", "put-rule", {
            "Name": name, "EventBusName": name, "EventPattern": json.dumps(pattern), "State": "ENABLED",
        })
        rule = aws("events", "describe-rule", "--name", name, "--event-bus-name", name)
    require_fields(rule, {"Arn": rule_arn, "State": "ENABLED"}, name)
    if json.loads(rule["EventPattern"]) != pattern:
        raise ValueError("EventBridge rule differs from the plan")
    expected = {"Id": "workflow", "Arn": workflow_arn, "RoleArn": target_role,
                "RetryPolicy": {"MaximumRetryAttempts": 2, "MaximumEventAgeInSeconds": 300}}
    targets = aws("events", "list-targets-by-rule", "--rule", name, "--event-bus-name", name)["Targets"]
    if targets and targets != [expected]:
        raise ValueError("Unexpected targets on the Lab 10 rule")
    if not targets and json_write("events", "put-targets", {"Rule": name, "EventBusName": name,
                                                             "Targets": [expected]})["FailedEntryCount"]:
        raise ValueError("EventBridge failed to associate the workflow")
    return name


def provision(plan: Json, bucket: Bucket, state: Path) -> Json:
    with TemporaryDirectory() as temporary:
        checkout = Path(temporary) / "download"
        for entry in plan["artifacts"]:
            if "/scripts/" not in entry["key"]:
                bucket.upload(entry, state / "artifacts" / entry["source"], checkout)
        initial = plan["initial_checkpoint"]
        if not bucket.call("list-objects-v2", "--prefix", initial["key"], "--max-keys", "1").get("Contents"):
            bucket.upload(initial, state / "artifacts" / initial["source"], checkout)
    controller = function(plan, state, "controller", "handle", [
        allow("s3:GetObject", [bucket_resource(plan, "checkpoint.json"), bucket_resource(plan, "manifests/*"),
                               bucket_resource(plan, "attempts/*")]),
        allow("s3:PutObject", [bucket_resource(plan, "checkpoint.json"), bucket_resource(plan, "attempts/*/work.json")]),
    ])
    job = glue(plan, bucket, state)
    topic, queue = notifications(plan)
    machine = workflow(plan, controller, topic)
    bus = events(plan, machine)
    return {"controller": controller, "job": job["Job"]["Name"], "topic": topic, "queue": queue,
            "workflow": machine, "bus": bus}
