# ADR 0005 — Athena Bronze experiment

**Status:** Accepted in Lab 07.

## Context

Bronze telemetry is partitioned NDJSON/GZIP. The Glue contract and the source manifest provide the types, partition values and locations needed for a query experiment.

## Decision

Use a dedicated Athena SQL workgroup with enforced SSE-S3 results, engine v3 and a 10 MiB scan cutoff. Create the exercise JSON table and the CTAS Parquet table in a separate Glue database. Use the same projected telemetry columns in both measurements. Preserve the input rows in the CTAS and apply event deduplication in the route activity query.

## Consequences

The run can reconcile outputs to the original batch and inspect query-level metrics. The small dataset provides a functional format comparison. The collected timings describe a single execution at this scale. The AWS resources and cleanup procedure are documented in the [Lab 07 guide](../labs/LAB_07.md).
