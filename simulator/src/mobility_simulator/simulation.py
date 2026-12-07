"""Generate logical events and emit deliveries on a virtual clock."""

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from heapq import heappop, heappush
from itertools import count
import json
from random import Random
from typing import Iterator
from uuid import NAMESPACE_URL, UUID, uuid5

from .config import SimulationConfig
from .contracts import Contracts
from .vehicles import Payload, Vehicle, build_fleet

TOPICS = {"vehicle_telemetry": "telemetry", "vehicle_events": "events"}


def utc_timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class Delivery:
    dataset: str
    mqtt_topic: str
    sent_time: str
    is_duplicate: bool
    validation_errors: tuple[str, ...]
    payload: Payload


def event_payload(
    vehicle: Vehicle, dataset: str, event_time: str, fields: Payload, namespace: UUID
) -> Payload:
    key = f"{vehicle.operator_id}/{vehicle.id}/{dataset}/{event_time}"
    return {
        "event_id": str(uuid5(namespace, key)),
        "schema_version": "1.0.0",
        "event_time": event_time,
        "operator_id": vehicle.operator_id,
        "vehicle_id": vehicle.id,
        "vehicle_type": vehicle.profile.vehicle_type,
        "propulsion_type": vehicle.profile.propulsion_type,
        "route_id": vehicle.route_id,
        "trip_id": f"{vehicle.id}-trip-01",
        **fields,
    }


def simulate(config: SimulationConfig, contracts: Contracts) -> Iterator[Delivery]:
    fleet_random = Random(config.seed)
    delivery_random = Random(config.seed + 1)
    fleet = build_fleet(config, fleet_random)
    config_key = json.dumps(asdict(config), sort_keys=True, default=utc_timestamp)
    namespace = uuid5(NAMESPACE_URL, f"mobility-data-space/lab02/{config_key}")
    pending: list[tuple[int, int, Delivery]] = []
    sequence = count()

    def schedule(vehicle: Vehicle, dataset: str, elapsed: int, fields: Payload) -> None:
        event_time = utc_timestamp(config.start_time + timedelta(seconds=elapsed))
        payload = event_payload(vehicle, dataset, event_time, fields, namespace)
        if delivery_random.random() < config.invalid_probability:
            if dataset == "vehicle_telemetry":
                payload["latitude_deg"] = 100
            else:
                payload["fault_code"] = ""

        send_at = elapsed
        if delivery_random.random() < config.delay_probability:
            send_at += delivery_random.randint(1, config.max_delay_seconds)
        duplicate = delivery_random.random() < config.duplicate_probability
        send_times = (send_at, send_at + 1) if duplicate else (send_at,)
        errors = contracts.errors(dataset, payload)
        topic = f"mobility/v1/{vehicle.operator_id}/{vehicle.id}/{TOPICS[dataset]}"
        for index, seconds in enumerate(send_times):
            delivery = Delivery(
                dataset=dataset,
                mqtt_topic=topic,
                sent_time=utc_timestamp(config.start_time + timedelta(seconds=seconds)),
                is_duplicate=index == 1,
                validation_errors=errors,
                payload=payload.copy(),
            )
            heappush(pending, (seconds, next(sequence), delivery))

    for elapsed in range(0, config.duration_seconds, config.interval_seconds):
        while pending and pending[0][0] <= elapsed:
            yield heappop(pending)[2]
        for vehicle in fleet:
            telemetry = vehicle.sample(elapsed, fleet_random)
            schedule(vehicle, "vehicle_telemetry", elapsed, telemetry)
            if fleet_random.random() < config.fault_probability:
                schedule(vehicle, "vehicle_events", elapsed, vehicle.fault(telemetry, fleet_random))

    while pending:
        yield heappop(pending)[2]
