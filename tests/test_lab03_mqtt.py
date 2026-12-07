from contextlib import contextmanager
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import paho.mqtt.client as mqtt
import pytest

from mobility_simulator import iot_mqtt, iot_verify
from mobility_simulator.iot_mqtt import MQTTError, NOT_AUTHORIZED, Session
from mobility_simulator.iot_plan import make_plan


PLAN = make_plan("123456789012", "1234567890123456")


def statements(identity: dict) -> dict:
    return {entry["Action"]: entry for entry in identity["policy"]["Statement"]}


def test_policies_bind_exact_client_ids_and_topics_within_aws_size_limit() -> None:
    observer = PLAN["observer"]
    first, second = PLAN["vehicles"]
    for identity in (first, second, observer):
        policy = identity["policy"]
        assert len(json.dumps(policy, separators=(",", ":"))) <= 2048
        assert not any(char in json.dumps(policy) for char in "*+#")
        assert statements(identity)["iot:Connect"]["Resource"][0].endswith(f"/{identity['client_id']}")

    for vehicle in (first, second):
        allows = statements(vehicle)
        assert allows["iot:Connect"]["Condition"] == {"Bool": {"iot:Connection.Thing.IsAttached": "true"}}
        root = f"mobility/v1/{vehicle['operator_id']}/{vehicle['vehicle_id']}"
        publish = [resource.split(":topic/")[1] for resource in allows["iot:Publish"]["Resource"]]
        assert {topic for topic in publish if topic.startswith("mobility/")} == {
            f"{root}/{family}" for family in ("telemetry", "events", "battery", "diagnostics")
        }
    assert set(statements(second)) == {"iot:Connect", "iot:Publish"}
    for action, resource in (("Subscribe", "topicfilter"), ("Receive", "topic")):
        topics = statements(observer)[f"iot:{action}"]["Resource"]
        assert [topic.split(f":{resource}/")[1] for topic in topics] == observer["topics"]
        shadow = statements(first)[f"iot:{action}"]["Resource"]
        assert {topic.split(f":{resource}/")[1] for topic in shadow} == {
            f"{first['shadow_prefix']}/{operation}/{status}"
            for operation in ("update", "get") for status in ("accepted", "rejected")
        }


def test_scenario_serializes_only_original_payload_and_is_reproducible() -> None:
    topics = PLAN["observer"]["topics"]
    deliveries = iot_verify.scenario(PLAN["run_id"], topics)
    assert len(deliveries) == 12
    assert deliveries == iot_verify.scenario(PLAN["run_id"], topics)
    assert len({delivery.payload["event_id"] for delivery in deliveries}) == 12
    assert {delivery.mqtt_topic for delivery in deliveries} == set(topics)
    for delivery in deliveries:
        assert json.loads(iot_verify.encode(delivery.payload)) == delivery.payload
    with pytest.raises(ValueError, match="exceeds"):
        iot_verify.encode("a" * 5000)


def test_mqtt_uses_qos_one_and_checks_negative_puback(monkeypatch: pytest.MonkeyPatch) -> None:
    client = Mock()
    client.publish.return_value = SimpleNamespace(rc=mqtt.MQTT_ERR_SUCCESS, mid=7)
    tls_context = Mock()
    make_client = Mock(return_value=client)
    monkeypatch.setattr(iot_mqtt.mqtt, "Client", make_client)
    monkeypatch.setattr(iot_mqtt.ssl, "create_default_context", Mock(return_value=tls_context))
    session = Session("vehicle", Path("ca.pem"), Path("credentials"))
    client.connect.return_value = mqtt.MQTT_ERR_SUCCESS
    client.loop.side_effect = lambda **kwargs: (
        client.on_connect(client, None, None, SimpleNamespace(value=0), None) or mqtt.MQTT_ERR_SUCCESS
    )
    session.connect("iot.example")
    make_client.assert_called_once_with(
        mqtt.CallbackAPIVersion.VERSION2, client_id="vehicle", protocol=mqtt.MQTTv5,
        reconnect_on_failure=False,
    )
    tls_context.load_cert_chain.assert_called_once_with(
        Path("credentials/certificate.pem"), Path("credentials/private.key")
    )
    client.tls_set_context.assert_called_once_with(tls_context)
    client.connect.assert_called_once_with("iot.example", port=8883, keepalive=60, clean_start=True)
    client.loop.side_effect = lambda **kwargs: (
        client.on_publish(client, None, 7, SimpleNamespace(value=NOT_AUTHORIZED), None) or mqtt.MQTT_ERR_SUCCESS
    )
    with pytest.raises(MQTTError) as denied:
        session.publish("unapproved", b"{}")
    assert denied.value.reason == NOT_AUTHORIZED
    client.publish.assert_called_once_with("unapproved", b"{}", qos=1, retain=False)


@pytest.mark.parametrize("reason", [None, 128, 151])
def test_ambiguous_transport_failure_cannot_prove_denial(reason: int | None) -> None:
    operation = Mock(side_effect=MQTTError("test", reason))
    with pytest.raises(MQTTError, match="could not be confirmed"):
        iot_verify.expect_denied("failure", operation)


def test_unexpected_acceptance_fails_negative_check() -> None:
    with pytest.raises(MQTTError, match="unexpectedly allowed"):
        iot_verify.expect_denied("failure", Mock())


def mqtt_message(topic: str, payload: bytes) -> mqtt.MQTTMessage:
    message = mqtt.MQTTMessage(topic=topic.encode())
    message.payload = payload
    message.qos = 1
    return message


def test_matching_event_id_with_changed_payload_fails_reconciliation() -> None:
    delivery = iot_verify.scenario(PLAN["run_id"], PLAN["observer"]["topics"])[0]
    observer = Mock()
    changed = iot_verify.encode({**delivery.payload, "speed_kmh": 9999})
    observer.receive.side_effect = lambda matches: matches(mqtt_message(delivery.mqtt_topic, changed))
    with pytest.raises(MQTTError, match="did not match"):
        iot_verify.confirm_delivery(observer, delivery, iot_verify.encode(delivery.payload))


def test_verification_runs_both_vehicles_denials_and_shadow(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture,
) -> None:
    (tmp_path / "plan.json").write_text(json.dumps(PLAN))
    (tmp_path / "endpoint.txt").write_text("example-ats.iot.us-east-2.amazonaws.com\n")
    deliveries = []
    saved = {}
    identities = {item["client_id"]: item for item in [*PLAN["vehicles"], PLAN["observer"]]}

    @contextmanager
    def open_session(endpoint, client_id, ca, credential):
        if client_id != credential.name:
            raise MQTTError("CONNECT refused", NOT_AUTHORIZED)
        actions = statements(identities[client_id])
        session = Mock()

        def subscribe(topics):
            granted = {resource.split(":topicfilter/")[1] for resource in actions["iot:Subscribe"]["Resource"]}
            if not set(topics) <= granted:
                raise MQTTError("SUBSCRIBE refused", NOT_AUTHORIZED)

        def publish(topic, body):
            granted = {resource.split(":topic/")[1] for resource in actions["iot:Publish"]["Resource"]}
            if topic not in granted:
                raise MQTTError("PUBLISH refused", NOT_AUTHORIZED)
            if topic.startswith("$aws/"):
                command = json.loads(body)
                if topic.endswith("/update"):
                    saved.update(command["state"]["reported"])
                response = {"state": {"reported": saved}, "clientToken": command["clientToken"], "version": 1}
                deliveries.append(mqtt_message(topic + "/accepted", iot_verify.encode(response)))
            else:
                deliveries.append(mqtt_message(topic, body))

        def receive(matches):
            while deliveries:
                message = deliveries.pop(0)
                if matches(message):
                    return message
            raise MQTTError("No matching delivery")

        session.publish.side_effect = publish
        session.subscribe.side_effect = subscribe
        session.receive.side_effect = receive
        yield session

    monkeypatch.setattr(iot_verify, "open_session", open_session)
    iot_verify.verify(tmp_path, tmp_path / "ca.pem")
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert sum(record["event"] == "mqtt_delivery_verified" for record in records) == 12
    assert {record["check"] for record in records if record["event"] == "mqtt_authorization_denied"} == {
        "wrong_client_id", "other_operator", "other_vehicle", "observer_wildcard",
    }
    assert records[-2]["event"] == "device_shadow_verified"
    assert records[-1] == {"event": "iot_verification_completed", "deliveries": 12}
