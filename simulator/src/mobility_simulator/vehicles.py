"""Synthetic fleet and operational state for the local simulator."""

from dataclasses import dataclass
from random import Random
from typing import TypeAlias

from .config import SimulationConfig

JsonScalar: TypeAlias = str | int | float | bool | None
Payload: TypeAlias = dict[str, JsonScalar]

DRIVE_SECONDS = 45
STOP_SECONDS = 15
CYCLE_SECONDS = DRIVE_SECONDS + STOP_SECONDS
ROUTE_LENGTH_KM = 3.0


@dataclass(frozen=True)
class VehicleProfile:
    vehicle_type: str
    propulsion_type: str
    cruise_kmh: float
    capacity: int
    energy_per_km: float = 0
    fuel_per_km: float = 0
    idle_fuel_per_hour: float = 0


PROFILES = {
    "diesel_bus": VehicleProfile(
        "bus", "diesel", cruise_kmh=36, capacity=70, fuel_per_km=0.42, idle_fuel_per_hour=2.0
    ),
    "electric_bus": VehicleProfile(
        "bus", "electric", cruise_kmh=34, capacity=65, energy_per_km=1.35
    ),
    "electric_train": VehicleProfile(
        "train", "electric", cruise_kmh=62, capacity=420, energy_per_km=12.0
    ),
}


def drive_seconds_at(age: int) -> int:
    cycles, phase = divmod(age, CYCLE_SECONDS)
    return cycles * DRIVE_SECONDS + min(phase, DRIVE_SECONDS)


@dataclass
class Vehicle:
    operator_id: str
    id: str
    route_id: str
    route_index: int
    profile: VehicleProfile
    phase_offset: int
    passengers: int
    stops_seen: int

    def sample(self, elapsed: int, random: Random) -> Payload:
        age = self.phase_offset + elapsed
        stopped = age % CYCLE_SECONDS >= DRIVE_SECONDS
        stops = (age + STOP_SECONDS) // CYCLE_SECONDS
        for _ in range(stops - self.stops_seen):
            change = random.randint(-max(1, self.profile.capacity // 12), self.profile.capacity // 8)
            self.passengers = min(self.profile.capacity, max(0, self.passengers + change))
        self.stops_seen = stops

        moving_seconds = drive_seconds_at(age) - drive_seconds_at(self.phase_offset)
        distance = self.profile.cruise_kmh * moving_seconds / 3600
        corridor_km = ROUTE_LENGTH_KM - abs(ROUTE_LENGTH_KM - distance % (2 * ROUTE_LENGTH_KM))
        diesel = self.profile.propulsion_type == "diesel"

        return {
            "latitude_deg": round(-23.55 + (self.route_index % 100) * 0.001, 6),
            "longitude_deg": round(-46.64 + corridor_km / 102, 6),
            "speed_kmh": 0 if stopped else self.profile.cruise_kmh,
            "odometer_km": round(distance, 4),
            "operating_hours": round(elapsed / 3600, 5),
            "engine_temperature_c": round(68 + 22 * min(moving_seconds / 180, 1), 1) if diesel else None,
            "fuel_consumed_l": round(
                distance * self.profile.fuel_per_km
                + (elapsed - moving_seconds) * self.profile.idle_fuel_per_hour / 3600,
                4,
            ) if diesel else None,
            "energy_consumed_kwh": None if diesel else round(distance * self.profile.energy_per_km, 4),
            "passenger_count": self.passengers,
            "door_state": "open" if stopped else "closed",
        }

    def fault(self, telemetry: Payload, random: Random) -> Payload:
        equipment_fault = "ENGINE_COOLING_WARNING" if self.profile.propulsion_type == "diesel" else "TRACTION_POWER_FAULT"
        operating_fault = "DOOR_OBSTRUCTION" if telemetry["door_state"] == "open" else "SPEED_SENSOR_FAULT"
        code = random.choice((operating_fault, equipment_fault))
        return {
            "event_type": "fault",
            "severity": "critical" if code == "TRACTION_POWER_FAULT" else "warning",
            "fault_code": code,
        }


def build_fleet(config: SimulationConfig, random: Random) -> list[Vehicle]:
    fleet = []
    route_offset = 0
    for operator in config.operators:
        vehicle_index = 0
        for kind, profile in PROFILES.items():
            for number in range(1, operator.fleet[kind] + 1):
                route_index = vehicle_index % len(operator.routes)
                phase = random.randrange(CYCLE_SECONDS)
                fleet.append(Vehicle(
                    operator_id=operator.id,
                    id=f"{kind.replace('_', '-')}-{number:03d}",
                    route_id=operator.routes[route_index],
                    route_index=route_offset + route_index,
                    profile=profile,
                    phase_offset=phase,
                    passengers=random.randint(0, profile.capacity // 2),
                    stops_seen=(phase + STOP_SECONDS) // CYCLE_SECONDS,
                ))
                vehicle_index += 1
        route_offset += len(operator.routes)
    return fleet
