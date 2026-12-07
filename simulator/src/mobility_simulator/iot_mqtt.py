"""Run bounded MQTT 5 operations using mutual TLS and QoS 1."""

from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
import ssl
from time import monotonic
from typing import Any

import paho.mqtt.client as mqtt

NOT_AUTHORIZED = 0x87
OPERATION_TIMEOUT = 5.0


class MQTTError(RuntimeError):
    """Report a transport or broker failure."""

    def __init__(self, message: str, reason: int | None = None) -> None:
        super().__init__(message)
        self.reason = reason


class Session:
    def __init__(self, client_id: str, ca: Path, credential: Path) -> None:
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5,
            reconnect_on_failure=False,
        )
        context = ssl.create_default_context(cafile=str(ca))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(credential / "certificate.pem", credential / "private.key")
        self.client.tls_set_context(context)
        self.client.connect_timeout = OPERATION_TIMEOUT
        self.messages: deque[mqtt.MQTTMessage] = deque()
        self.connected: int | None = None
        self.disconnected: int | None = None
        self.published: dict[int, int] = {}
        self.subscribed: dict[int, list[int]] = {}
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_publish = self.on_publish
        self.client.on_subscribe = self.on_subscribe
        self.client.on_message = self.on_message

    def on_connect(
        self, client: mqtt.Client, userdata: Any, flags: mqtt.ConnectFlags,
        reason: mqtt.ReasonCode, properties: mqtt.Properties | None,
    ) -> None:
        self.connected = reason.value

    def on_disconnect(
        self, client: mqtt.Client, userdata: Any, flags: mqtt.DisconnectFlags,
        reason: mqtt.ReasonCode, properties: mqtt.Properties | None,
    ) -> None:
        if flags.is_disconnect_packet_from_server:
            self.disconnected = reason.value

    def on_publish(
        self, client: mqtt.Client, userdata: Any, mid: int,
        reason: mqtt.ReasonCode, properties: mqtt.Properties | None,
    ) -> None:
        self.published[mid] = reason.value

    def on_subscribe(
        self, client: mqtt.Client, userdata: Any, mid: int,
        reasons: list[mqtt.ReasonCode], properties: mqtt.Properties | None,
    ) -> None:
        self.subscribed[mid] = [reason.value for reason in reasons]

    def on_message(self, client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        if len(self.messages) >= 200:
            raise MQTTError("MQTT receive buffer exceeded 200 messages.")
        self.messages.append(message)

    def wait(self, ready: Callable[[], bool], operation: str) -> None:
        deadline = monotonic() + OPERATION_TIMEOUT
        while not ready():
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise MQTTError(f"Timed out waiting for {operation}.")
            result = self.client.loop(timeout=min(remaining, 0.2))
            if self.disconnected is not None:
                raise MQTTError(f"{operation}: broker disconnected with code {self.disconnected}.", self.disconnected)
            if result != mqtt.MQTT_ERR_SUCCESS and not ready():
                raise MQTTError(f"{operation}: {mqtt.error_string(result)}")

    def connect(self, endpoint: str) -> None:
        result = self.client.connect(endpoint, port=8883, keepalive=60, clean_start=True)
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f"CONNECT: {mqtt.error_string(result)}")
        self.wait(lambda: self.connected is not None, "CONNACK")
        if self.connected != 0:
            raise MQTTError(f"CONNECT refused with code {self.connected}.", self.connected)

    def subscribe(self, topics: list[str]) -> None:
        result, mid = self.client.subscribe([(topic, 1) for topic in topics])
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f"SUBSCRIBE: {mqtt.error_string(result)}")
        self.wait(lambda: mid in self.subscribed, "SUBACK")
        reasons = self.subscribed.pop(mid)
        if reasons != [1] * len(topics):
            reason = reasons[0] if len(reasons) == 1 else None
            raise MQTTError(f"SUBSCRIBE did not grant QoS 1: {reasons}.", reason)

    def publish(self, topic: str, body: bytes) -> None:
        info = self.client.publish(topic, body, qos=1, retain=False)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f"PUBLISH: {mqtt.error_string(info.rc)}")
        self.wait(lambda: info.mid in self.published, "PUBACK")
        reason = self.published.pop(info.mid)
        if reason >= 128:
            raise MQTTError(f"PUBLISH refused with code {reason}.", reason)

    def receive(self, matches: Callable[[mqtt.MQTTMessage], bool]) -> mqtt.MQTTMessage:
        matched = None

        def find_match() -> bool:
            nonlocal matched
            while self.messages:
                message = self.messages.popleft()
                if matches(message):
                    matched = message
                    return True
            return False

        self.wait(find_match, "matching MQTT delivery")
        assert matched is not None
        return matched


@contextmanager
def open_session(
    endpoint: str, client_id: str, ca: Path, credential: Path
) -> Iterator[Session]:
    session = Session(client_id, ca, credential)
    try:
        session.connect(endpoint)
        yield session
    finally:
        session.client.disconnect()
