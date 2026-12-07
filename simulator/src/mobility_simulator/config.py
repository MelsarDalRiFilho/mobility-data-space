"""Validate and load external simulation settings."""

from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
from typing import NoReturn

from .contracts import Contracts


@dataclass(frozen=True)
class OperatorConfig:
    id: str
    routes: tuple[str, ...]
    fleet: dict[str, int]


@dataclass(frozen=True)
class SimulationConfig:
    seed: int
    start_time: datetime
    duration_seconds: int
    interval_seconds: int
    fault_probability: float
    invalid_probability: float
    duplicate_probability: float
    delay_probability: float
    max_delay_seconds: int
    operators: tuple[OperatorConfig, ...]


def reject_nonfinite(value: str) -> NoReturn:
    raise ValueError(f"Non-finite JSON number: {value}")


def load_config(path: Path, contracts: Contracts) -> SimulationConfig:
    options = json.loads(path.read_text(encoding="utf-8"), parse_constant=reject_nonfinite)
    issues = contracts.errors("simulation_config", options)
    if issues:
        raise ValueError(f"Invalid simulation configuration: {'; '.join(issues)}")

    operators = tuple(
        OperatorConfig(
            operator["id"], tuple(operator["routes"]),
            {kind: int(quantity) for kind, quantity in operator["fleet"].items()},
        )
        for operator in options.pop("operators")
    )
    if len({operator.id for operator in operators}) != len(operators):
        raise ValueError("Operator IDs must be unique.")
    if not any(count for operator in operators for count in operator.fleet.values()):
        raise ValueError("The configuration must contain at least one vehicle.")

    for name in ("seed", "duration_seconds", "interval_seconds", "max_delay_seconds"):
        options[name] = int(options[name])

    seconds, separator, fraction = options.pop("start_time").removesuffix("Z").partition(".")
    iso_time = f"{seconds}{separator}{fraction[:6].ljust(6, '0')}" if separator else seconds
    start_time = datetime.fromisoformat(f"{iso_time}+00:00")
    return SimulationConfig(start_time=start_time, operators=operators, **options)
