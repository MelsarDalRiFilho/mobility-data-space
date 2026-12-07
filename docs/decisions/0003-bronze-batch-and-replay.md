# ADR 0003 — Bronze batch layout and replay

**Status:** Accepted in Lab 05.

## Context

Firehose already delivers telemetry by UTC arrival hour. Registry snapshots and GTFS Schedule archives arrive as files with separate provenance and cadence. Downstream processing must reproduce the source objects even when telemetry includes older events or duplicates.

## Decision

Keep Firehose keys and bytes as delivered. Store batch files by UTC ingestion date and batch ID, and scope GTFS archives by feed ID. Preserve the uploaded CSV and ZIP bytes. Publish a v1 manifest after verifying every object's size and SHA-256. Replay uses the manifest's exact object keys and retains original records and timestamps. Use conditional writes for new objects.

Keep the small lab objects available in S3 Standard. Scope the disabled 30-day expiration rule to disposable lab artifacts. The shared bucket lifecycle configuration is read as a whole and checked after modification.

## Consequences

Arrival partitions support ingestion-window selection. A consumer targeting an event-time window must account for late arrivals. Manifest reads give a stable input set and detect changed or missing source objects. Retention changes require coordination with consumers that depend on replay. See the [Lab 05 guide](../labs/LAB_05.md) for operational checks.
