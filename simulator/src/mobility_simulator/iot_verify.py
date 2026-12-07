"""Verify simulator delivery, MQTT authorization and Device Shadow on AWS IoT Core."""

from argparse import ArgumentParser
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import replace
from itertools import islice
import json
from pathlib import Path
import re
from typing import Any
from uuid import uuid4

from paho.mqtt.client import MQTTMessage

from .__main__ import log
from .config import load_config
from .contracts import Contracts
from .iot_mqtt import MQTTError, NOT_AUTHORIZED, Session, open_session
from .iot_plan import REGION, SIMULATION, make_plan
from .simulation import Delivery, TOPICS, simulate

MAX_DELIVERIES = 180
MAX_PAYLOAD_BYTES = 5_000


def encode(body: object) -> bytes:
    encoded = json.dumps(body, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"Payload exceeds {MAX_PAYLOAD_BYTES} bytes.")
    return encoded


def scenario(run_id: str, topics: list[str]) -> list[Delivery]:
    contracts = Contracts()
    config = load_config(SIMULATION, contracts)
    config = replace(config, seed=config.seed + int(run_id, 36))
    deliveries = list(islice(simulate(config, contracts), MAX_DELIVERIES + 1))
    if len(deliveries) > MAX_DELIVERIES:
        raise ValueError(f"The lab allows at most {MAX_DELIVERIES} telemetry and event deliveries.")
    if {delivery.mqtt_topic for delivery in deliveries} != set(topics):
        raise ValueError("Simulated topics do not match the observer plan.")
    for delivery in deliveries:
        payload = delivery.payload
        expected_topic = f"mobility/v1/{payload['operator_id']}/{payload['vehicle_id']}/{TOPICS[delivery.dataset]}"
        if delivery.validation_errors or delivery.mqtt_topic != expected_topic:
            raise ValueError("Simulation returned an invalid payload or inconsistent topic.")
        encode(payload)
    return deliveries


def confirm_delivery(observer: Session, delivery: Delivery, body: bytes) -> None:
    event_id = delivery.payload["event_id"]

    def matches(message: MQTTMessage) -> bool:
        if message.topic != delivery.mqtt_topic:
            return False
        payload = json.loads(message.payload)
        if not isinstance(payload, dict) or payload.get("event_id") != event_id:
            return False
        if message.payload != body or message.retain or message.qos != 1:
            raise MQTTError(f"Delivery with event ID {event_id} did not match the publication.")
        return True

    observer.receive(matches)
    log("mqtt_delivery_verified", topic=delivery.mqtt_topic, event_id=str(event_id))


def expect_denied(label: str, operation: Callable[[], None]) -> None:
    try:
        operation()
    except MQTTError as error:
        if error.reason != NOT_AUTHORIZED:
            raise MQTTError(f"{label}: authorization could not be confirmed. {error}") from error
        log("mqtt_authorization_denied", check=label, reason=error.reason)
        return
    raise MQTTError(f"{label}: broker unexpectedly allowed the operation.")


def shadow_request(session: Session, topic: str, body: dict[str, object]) -> dict[str, Any]:
    token = uuid4().hex
    session.publish(topic, encode({**body, "clientToken": token}))

    def matches(message: MQTTMessage) -> bool:
        if message.topic not in {f"{topic}/accepted", f"{topic}/rejected"}:
            return False
        payload = json.loads(message.payload)
        return isinstance(payload, dict) and payload.get("clientToken") == token

    response = session.receive(matches)
    payload = json.loads(response.payload)
    if response.topic == f"{topic}/rejected":
        raise MQTTError(f"Shadow request rejected with service code {payload.get('code')}.")
    return payload


def verify_shadow(session: Session, prefix: str) -> None:
    reported = {"lab_test": uuid4().hex, "operating": True}
    session.subscribe([
        f"{prefix}/{action}/{status}"
        for action in ("update", "get")
        for status in ("accepted", "rejected")
    ])
    shadow_request(session, f"{prefix}/update", {"state": {"reported": reported}})
    result = shadow_request(session, f"{prefix}/get", {})
    state = result.get("state")
    if not isinstance(state, dict) or state.get("reported") != reported:
        raise MQTTError("Device Shadow did not return the reported state.")
    log("device_shadow_verified", version=result.get("version"))


def verify(directory: Path, ca: Path) -> None:
    plan = json.loads((directory / "plan.json").read_text(encoding="utf-8"))
    if plan != make_plan(plan["account"], plan["run_id"]):
        raise ValueError("Saved plan differs from the Lab 03 inventory.")
    endpoint = (directory / "endpoint.txt").read_text(encoding="utf-8").strip()
    if not re.fullmatch(rf"[a-z0-9]+-ats\.iot\.{REGION}\.amazonaws\.com", endpoint):
        raise ValueError(f"Expected an account-specific AWS IoT ATS endpoint in {REGION}.")
    observer_id = plan["observer"]["client_id"]
    topics = plan["observer"]["topics"]
    first, second = plan["vehicles"]
    deliveries = scenario(plan["run_id"], topics)

    def connect(client_id: str, credential_id: str | None = None) -> AbstractContextManager[Session]:
        return open_session(endpoint, client_id, ca, directory / (credential_id or client_id))

    with connect(observer_id) as observer:
        observer.subscribe(topics)
        for vehicle in (first, second):
            with connect(vehicle["client_id"]) as publisher:
                for delivery in deliveries:
                    if delivery.payload["operator_id"] == vehicle["operator_id"]:
                        body = encode(delivery.payload)
                        publisher.publish(delivery.mqtt_topic, body)
                        confirm_delivery(observer, delivery, body)

    def use_wrong_client_id() -> None:
        with connect(f"{first['client_id']}-invalid", first["client_id"]):
            pass

    expect_denied("wrong_client_id", use_wrong_client_id)
    marker = encode({"lab_probe": uuid4().hex})
    foreign_topics = {
        "other_operator": f"mobility/v1/{second['operator_id']}/{second['vehicle_id']}/telemetry",
        "other_vehicle": f"mobility/v1/{first['operator_id']}/lab03-{plan['run_id']}-probe/telemetry",
    }

    def publish_foreign(topic: str) -> None:
        with connect(first["client_id"]) as publisher:
            publisher.publish(topic, marker)

    for name, topic in foreign_topics.items():
        expect_denied(name, lambda: publish_foreign(topic))

    def subscribe_outside_scope() -> None:
        with connect(observer_id) as observer:
            observer.subscribe(["mobility/v1/#"])

    expect_denied("observer_wildcard", subscribe_outside_scope)
    with connect(first["client_id"]) as publisher:
        verify_shadow(publisher, first["shadow_prefix"])
    log("iot_verification_completed", deliveries=len(deliveries))


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--ca", required=True, type=Path)
    args = parser.parse_args()
    try:
        verify(args.state, args.ca)
    except (OSError, KeyError, TypeError, ValueError, MQTTError) as error:
        log("iot_verification_failed", error=str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
