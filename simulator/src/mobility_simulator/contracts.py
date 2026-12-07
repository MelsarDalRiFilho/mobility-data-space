"""Load versioned JSON Schema contracts without resolving external resources."""

import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError
from referencing import Registry, Resource

SCHEMA_ROOT = Path(__file__).resolve().parents[3] / "schemas" / "v1"
SCHEMA_NAMES = ("vehicle_message", "vehicle_telemetry", "vehicle_events", "simulation_config")


class Contracts:
    def __init__(self, schema_root: Path = SCHEMA_ROOT) -> None:
        schemas = {
            name: json.loads((schema_root / f"{name}.json").read_text(encoding="utf-8"))
            for name in SCHEMA_NAMES
        }
        registry = Registry().with_resources(
            (schema["$id"], Resource.from_contents(schema)) for schema in schemas.values()
        )
        self.validators: dict[str, Draft202012Validator] = {}
        for name, schema in schemas.items():
            Draft202012Validator.check_schema(schema)
            self.validators[name] = Draft202012Validator(
                schema, registry=registry, format_checker=Draft202012Validator.FORMAT_CHECKER
            )

    def errors(self, name: str, payload: Any) -> tuple[str, ...]:
        return tuple(self._describe_error(error) for error in self.validators[name].iter_errors(payload))

    @staticmethod
    def _describe_error(error: ValidationError) -> str:
        path = ".".join(map(str, error.absolute_path)) or "$"
        return f"{path}: {error.message}"
