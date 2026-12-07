# ADR 0007 — Gold metrics for observed telemetry

**Status:** Accepted in Lab 09.

Publish run-scoped fleet and route facts at UTC daily grain, with dimensions for observed registry keys. Keep additive sums and denominators so Athena can aggregate ratios across vehicles. Derive counter deltas within ordered, contiguous intervals and attribute route mileage only when both endpoints identify the same trip and route. Preserve missing measurements as null and report eligible coverage. Publish no maintenance or battery health metric without its source.
