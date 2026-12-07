# ADR 0010 — Observability and Terraform state

Status: accepted for Lab 12.

## Context

The incremental workflow needs signals that correlate with a failed promotion and its recovery. The lab also needs to adopt one existing resource under Terraform while providing a narrow deployment path for new telemetry infrastructure.

## Decision

Use Step Functions metrics for workflow failures and duration. Write low-cardinality EMF from the controller for promotion latency and quarantine totals. Apply the monitoring stack from a locked S3 state scoped to the run. Import the Athena publisher workgroup into a separate private state and require a plan with zero changes. Scope the GitHub OIDC deploy role to the monitoring stack and the main branch.

## Consequences

Each workflow run has its own alarms, metrics and log retention. Request identifiers correlate individual attempts in logs. The monitoring deployment cannot modify the adopted workgroup. The operations guide records the verification and cleanup procedures. [Lab 12](../labs/LAB_12.md)
