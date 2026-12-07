"""Write simulator deliveries as newline-delimited JSON."""

from argparse import ArgumentParser
from contextlib import nullcontext
from dataclasses import asdict
import json
from pathlib import Path
import sys

from .config import load_config
from .contracts import Contracts
from .simulation import simulate


def log(event: str, **details: str | int | None) -> None:
    print(json.dumps({"event": event, **details}, sort_keys=True), file=sys.stderr)


def main() -> int:
    parser = ArgumentParser(description="Generate local vehicle events and telemetry.")
    parser.add_argument("--config", required=True, type=Path, help="Simulation settings JSON file.")
    parser.add_argument("--output", type=Path, help="New NDJSON output file. Defaults to stdout.")
    args = parser.parse_args()

    records = invalid = duplicates = 0
    try:
        contracts = Contracts()
        config = load_config(args.config, contracts)
        stream = args.output.open("x", encoding="utf-8") if args.output else nullcontext(sys.stdout)
        with stream as output:
            for delivery in simulate(config, contracts):
                output.write(json.dumps(asdict(delivery), sort_keys=True, allow_nan=False) + "\n")
                records += 1
                invalid += bool(delivery.validation_errors)
                duplicates += delivery.is_duplicate
    except (OSError, ValueError, OverflowError) as error:
        log("simulation_failed", error=str(error), records=records)
        return 1

    log(
        "simulation_completed",
        records=records,
        invalid=invalid,
        duplicates=duplicates,
        output=str(args.output) if args.output else None,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
