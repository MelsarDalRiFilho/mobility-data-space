# ADR 0004 — Bronze catalog contract and crawler discovery

**Status:** Accepted in Lab 06.

## Context

The Bronze layer contains telemetry GZIP, registry CSV files and a GTFS archive. Inference from a small telemetry sample can assign types based on the observed values. Analytics requires a stable versioned contract.

## Decision

Use two scoped Glue databases. Run an on-demand telemetry crawler in the discovery database. Declare external telemetry and registry tables in the contract database and register their partitions from the Lab 05 manifest. Retain the original multi-file GTFS ZIP in Bronze as a source artifact.

Use the Hive JSON SerDe for line-delimited telemetry and OpenCSVSerde for CSV fields that may include quoting. Keep identifier and partition fields as strings. Use `bigint` for epoch milliseconds, `string` for the original UTC event timestamp and a struct for telemetry payload fields.

## Consequences

The declared tables provide the planned Athena entry point. The discovery catalog shows the inferred schema for comparison. The manifest determines the partitions of the declared tables, so new ingestion batches require explicit registration. Check type changes against consumers before updating published metadata.
