"""Compare Direct PUT delivery, Kinesis delivery and an independent consumer."""

from base64 import b64decode, b64encode
from collections import Counter
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from infra.glue.lab06 import json_write, optional, require_fields
from infra.orchestration.resources import TAGS, allow, arn, bucket_resource, function, role
from pipelines.bronze.bronze_data import MAX_BYTES, Json, dump, read_json, sha256
from pipelines.bronze.lab05 import AwsError, Bucket, aws


def stream_details(plan: Json) -> Json:
    name = plan["resources"]["stream"]
    return optional("kinesis", "describe-stream-summary", "--stream-name", name,
                    missing="ResourceNotFoundException").get("StreamDescriptionSummary", {})


def await_stream(plan: Json, encrypted: bool) -> Json:
    deadline = monotonic() + 150
    while monotonic() < deadline:
        stream = stream_details(plan)
        if stream and stream["StreamStatus"] == "ACTIVE" and (
            not encrypted or stream["EncryptionType"] == "KMS"
        ):
            require_fields(stream, {"OpenShardCount": 1, "RetentionPeriodHours": 24,
                                    "StreamModeDetails": {"StreamMode": "PROVISIONED"}}, "Kinesis stream")
            return stream
        sleep(4)
    raise ValueError("Kinesis did not become active in time")


def provision_kinesis(plan: Json) -> str:
    name = plan["resources"]["stream"]
    stream = stream_details(plan)
    if not stream:
        json_write("kinesis", "create-stream", {
            "StreamName": name, "ShardCount": 1, "StreamModeDetails": {"StreamMode": "PROVISIONED"},
        })
    stream = await_stream(plan, encrypted=False)
    tags = aws("kinesis", "list-tags-for-stream", "--stream-name", name).get("Tags", [])
    if not tags:
        json_write("kinesis", "add-tags-to-stream", {"StreamName": name, "Tags": TAGS})
    elif {tag["Key"]: tag["Value"] for tag in tags} != TAGS:
        raise ValueError("Unexpected tags on the Kinesis stream")
    if stream["EncryptionType"] == "NONE":
        json_write("kinesis", "start-stream-encryption", {
            "StreamName": name, "EncryptionType": "KMS", "KeyId": "alias/aws/kinesis",
        })
    return await_stream(plan, encrypted=True)["StreamARN"]


def firehose_specs(plan: Json, stream: str) -> tuple[str, dict[str, Json]]:
    names = plan["resources"]
    source_arns = [arn(plan, "firehose", "deliverystream/" + names[mode]) for mode in ("direct", "kinesis")]
    target = bucket_resource(plan)
    role_arn = role(plan, names["stream"] + "-firehose", "firehose", source_arns, [
        allow(["s3:GetBucketLocation", "s3:ListBucketMultipartUploads"], target),
        allow("s3:ListBucket", target, Condition={"StringLikeIfExists": {"s3:prefix": ["", plan["prefix"] + "*"]}}),
        allow(["s3:PutObject", "s3:GetObject", "s3:AbortMultipartUpload"], bucket_resource(plan, "streams/*")),
        allow(["kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:GetRecords",
               "kinesis:GetShardIterator", "kinesis:ListShards"], stream),
    ])
    specs = {}
    for mode in ("direct", "kinesis"):
        base = plan["prefix"] + f"streams/{mode}/"
        specs[mode] = {
            "DeliveryStreamName": names[mode],
            "DeliveryStreamType": "DirectPut" if mode == "direct" else "KinesisStreamAsSource",
            "ExtendedS3DestinationConfiguration": {
                "RoleARN": role_arn, "BucketARN": target, "Prefix": base + "data/",
                "ErrorOutputPrefix": base + "errors/!{firehose:error-output-type}/",
                "BufferingHints": {"SizeInMBs": 1, "IntervalInSeconds": 60},
                "CompressionFormat": "GZIP",
                "ProcessingConfiguration": {"Enabled": True, "Processors": [{"Type": "AppendDelimiterToRecord"}]},
            },
            "Tags": [{"Key": key, "Value": value} for key, value in TAGS.items()],
        }
        if mode == "kinesis":
            specs[mode]["KinesisStreamSourceConfiguration"] = {"KinesisStreamARN": stream, "RoleARN": role_arn}
    return role_arn, specs


def provision_firehose(plan: Json, stream: str) -> Json:
    _, specs = firehose_specs(plan, stream)
    for spec in specs.values():
        args = ("--delivery-stream-name", spec["DeliveryStreamName"])
        existing = optional("firehose", "describe-delivery-stream", *args, missing="ResourceNotFoundException")
        if not existing:
            for attempt in range(4):
                try:
                    json_write("firehose", "create-delivery-stream", spec)
                    break
                except AwsError as error:
                    if not error.has_code("InvalidArgumentException") or "unable to assume role" not in str(error) or attempt == 3:
                        raise
                    sleep(4 * 2 ** attempt)
    values = {}
    deadline = monotonic() + 160
    while monotonic() < deadline:
        for mode, spec in specs.items():
            if mode in values:
                continue
            stream_data = aws("firehose", "describe-delivery-stream", "--delivery-stream-name",
                              spec["DeliveryStreamName"])["DeliveryStreamDescription"]
            if stream_data["DeliveryStreamStatus"] == "ACTIVE":
                require_fields(stream_data, {"DeliveryStreamType": spec["DeliveryStreamType"]}, mode)
                if mode == "kinesis":
                    require_fields(stream_data["Source"]["KinesisStreamSourceDescription"],
                                   spec["KinesisStreamSourceConfiguration"], mode)
                destination, = stream_data["Destinations"]
                actual = destination["ExtendedS3DestinationDescription"]
                config = spec["ExtendedS3DestinationConfiguration"]
                require_fields(actual, {key: value for key, value in config.items()
                                        if key != "ProcessingConfiguration"}, mode)
                processing = actual["ProcessingConfiguration"]
                if not processing["Enabled"] or [item["Type"] for item in processing["Processors"]] != [
                    "AppendDelimiterToRecord",
                ]:
                    raise ValueError("Unexpected Firehose record processors")
                values[mode] = stream_data
        if len(values) == len(specs):
            return values
        sleep(5)
    raise ValueError("Firehose streams did not become active in time")


def provision_consumer(plan: Json, state: Path, stream: str) -> Json:
    consumer = function(plan, state, "consumer", "consume", [
        allow(["kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:GetRecords",
               "kinesis:GetShardIterator", "kinesis:ListShards"], stream),
        allow("kinesis:ListStreams", "*"),
        allow(["s3:PutObject", "s3:GetObject"], bucket_resource(plan, "consumer/*")),
    ], stream=stream)
    fields = {
        "EventSourceArn": stream, "FunctionName": consumer, "BatchSize": 10,
        "MaximumRetryAttempts": 2, "MaximumRecordAgeInSeconds": 300, "ParallelizationFactor": 1,
    }
    existing = aws("lambda", "list-event-source-mappings", "--function-name", consumer,
                   "--event-source-arn", stream)["EventSourceMappings"]
    mapping = existing[0] if len(existing) == 1 else None
    if len(existing) > 1:
        raise ValueError("Unexpected number of consumer mappings")
    if mapping is None:
        for attempt in range(4):
            try:
                mapping = json_write("lambda", "create-event-source-mapping", {
                    **fields, "StartingPosition": "TRIM_HORIZON", "Enabled": True,
                })
                break
            except AwsError as error:
                if not error.has_code("InvalidParameterValueException") or "Trusted Entity" not in str(error) or attempt == 3:
                    raise
                sleep(4 * 2 ** attempt)
    deadline = monotonic() + 150
    while monotonic() < deadline:
        mapping = aws("lambda", "get-event-source-mapping", "--uuid", mapping["UUID"])
        if mapping["State"] == "Enabled":
            expected = {**fields, "FunctionArn": fields["FunctionName"]}
            del expected["FunctionName"]
            require_fields(mapping, expected, "Kinesis Lambda consumer")
            return mapping
        sleep(4)
    raise ValueError("The Kinesis consumer did not become enabled")


def send(plan: Json, state: Path, mode: str, records: list[bytes]) -> datetime:
    intent = state / f"{mode}-intent.json"
    if intent.exists():
        return datetime.fromisoformat(read_json(intent)["submitted_at"])
    instant = datetime.now(timezone.utc)
    with intent.open("xb") as handle:
        handle.write(dump({"submitted_at": instant.isoformat(), "records": len(records)}))
    pending = []
    for data in records:
        item = {"Data": b64encode(data).decode()}
        if mode == "kinesis":
            event = json.loads(data)["payload"]
            item["PartitionKey"] = f"{event['operator_id']}/{event['vehicle_id']}"
        pending.append(item)
    trail = []
    for attempt in range(3):
        if mode == "direct":
            response = json_write("firehose", "put-record-batch",
                                  {"DeliveryStreamName": plan["resources"][mode], "Records": pending})
            receipts = response["RequestResponses"]
        else:
            response = json_write("kinesis", "put-records", {"StreamName": plan["resources"]["stream"], "Records": pending})
            receipts = response["Records"]
        trail.append(response)
        (state / f"{mode}-receipts.json").write_bytes(dump({"attempts": trail}))
        pending = [item for item, receipt in zip(pending, receipts, strict=True) if receipt.get("ErrorCode")]
        if not pending:
            return instant
        if attempt < 2:
            sleep(2 ** attempt)
    raise ValueError(f"Some {mode} records were rejected after bounded retries")


def fetch_json(bucket: Bucket, key: str, target: Path) -> Json:
    metadata = bucket.call("get-object", "--key", key, str(target))
    if metadata.get("ServerSideEncryption") != "AES256" or target.stat().st_size > MAX_BYTES:
        raise ValueError("Unexpected comparison object")
    return read_json(target)


def compare_s3(
    plan: Json, bucket: Bucket, state: Path, expected: Counter[str], starts: dict[str, datetime],
) -> Json:
    seen = {mode: set() for mode in starts}
    counters: dict[str, Counter[str]] = {mode: Counter() for mode in starts}
    delays: dict[str, list[float]] = {mode: [] for mode in starts}
    objects: dict[str, list[Json]] = {mode: [] for mode in starts}
    deadline = monotonic() + 380
    while monotonic() < deadline:
        for mode in starts:
            base = plan["prefix"] + f"streams/{mode}/"
            failures = bucket.call("list-objects-v2", "--prefix", base + "errors/").get("Contents", [])
            if failures:
                raise ValueError(f"{mode} emitted error objects")
            for item in bucket.call("list-objects-v2", "--prefix", base + "data/").get("Contents", []):
                key = item["Key"]
                if key in seen[mode]:
                    continue
                target = state / f"{mode}-{len(seen[mode]) + 1}.ndjson.gz"
                metadata = bucket.call("get-object", "--key", key, "--if-match", item["ETag"], str(target))
                if metadata.get("ServerSideEncryption") != "AES256":
                    raise ValueError("Comparison delivery is missing SSE-S3")
                with gzip.open(target, "rb") as contents:
                    raw = contents.read(MAX_BYTES + 1)
                if not raw or len(raw) > MAX_BYTES:
                    raise ValueError("Expected bounded, nonempty Firehose data")
                # AppendDelimiterToRecord may delimit adjacent records without a final LF.
                counters[mode].update(sha256(line) for line in raw.removesuffix(b"\n").split(b"\n"))
                if counters[mode] - expected:
                    raise ValueError(f"{mode} delivered unexpected record content or multiplicity")
                seen[mode].add(key)
                epoch = datetime.fromisoformat(item["LastModified"].replace("Z", "+00:00"))
                delays[mode].append(max(0, (epoch - starts[mode]).total_seconds()))
                objects[mode].append(item)
        if all(count == expected for count in counters.values()):
            (state / "stream-objects.json").write_bytes(dump(objects))
            return {mode: {"records": sum(counters[mode].values()), "objects": len(seen[mode]),
                           "bytes": sum(item["Size"] for item in objects[mode]),
                           "first_object_seconds": round(min(delays[mode]), 3),
                           "last_object_seconds": round(max(delays[mode]), 3)} for mode in starts}
        sleep(8)
    raise ValueError("Timed out reconciling Firehose objects")


def replay_stream(plan: Json, expected: Counter[str], state: Path) -> Json:
    name = plan["resources"]["stream"]
    shard, = aws("kinesis", "list-shards", "--stream-name", name)["Shards"]
    iterator = aws("kinesis", "get-shard-iterator", "--stream-name", name, "--shard-id", shard["ShardId"],
                   "--shard-iterator-type", "TRIM_HORIZON")["ShardIterator"]
    records = {}
    for _ in range(12):
        response = aws("kinesis", "get-records", "--shard-iterator", iterator, "--limit", "100")
        for record in response["Records"]:
            records[record["SequenceNumber"]] = sha256(b64decode(record["Data"], validate=True))
        if Counter(records.values()) == expected:
            (state / "kinesis-replay.json").write_bytes(dump({"shard": shard["ShardId"], "sequence_hashes": records}))
            return records
        if Counter(records.values()) - expected:
            raise ValueError("Unexpected content in Kinesis replay")
        iterator = response["NextShardIterator"]
        sleep(1)
    raise ValueError("Kinesis replay did not recover the approved records")


def verify_consumer(plan: Json, bucket: Bucket, sequences: Json, state: Path) -> None:
    deadline = monotonic() + 95
    proofs = {}
    with TemporaryDirectory() as temporary:
        while monotonic() < deadline:
            listed = bucket.call("list-objects-v2", "--prefix", plan["prefix"] + "consumer/")
            for item in listed.get("Contents", []):
                key = item["Key"]
                if key not in proofs:
                    proofs[key] = fetch_json(bucket, key, Path(temporary) / "proof")
            if len(proofs) >= len(sequences):
                actual = {value["sequence"]: value["sha256"] for value in proofs.values()}
                if actual != sequences or len(proofs) != len(sequences):
                    raise ValueError("Lambda consumer differs from the independent Kinesis replay")
                (state / "consumer-proofs.json").write_bytes(dump(proofs))
                return
            sleep(4)
    raise ValueError("Independent Kinesis consumer did not read all records")


def compare(plan: Json, bucket: Bucket, state: Path, replay: bytes) -> Json:
    records = replay.splitlines()
    expected = Counter(map(sha256, records))
    stream = provision_kinesis(plan)
    firehose = provision_firehose(plan, stream)
    mapping = provision_consumer(plan, state, stream)
    (state / "stream-resources.json").write_bytes(dump({"kinesis": stream, "firehose": firehose, "consumer": mapping}))
    starts = {mode: send(plan, state, mode, records) for mode in ("direct", "kinesis")}
    delivery = compare_s3(plan, bucket, state, expected, starts)
    sequences = replay_stream(plan, expected, state)
    verify_consumer(plan, bucket, sequences, state)
    return {"firehose": delivery, "lambda_records": len(sequences), "kinesis_replay_records": len(sequences),
            "payload_bytes_per_path": sum(map(len, records)), "distinct_records": len(expected)}
