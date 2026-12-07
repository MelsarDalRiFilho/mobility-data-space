# ADR 0009 — Governed Iceberg products

Status: accepted for Lab 11.

## Context

The incremental Gold outputs are immutable Parquet files referenced by a checkpoint. The lab needs to demonstrate transactional table updates and prove that consumers can see only their contracted subset of data.

## Decision

Create two Iceberg v2 products in a dedicated catalog database and use Athena engine 3 to publish a fixed synthetic dataset. Run the merge, schema change and historical query before registering the data prefix with Lake Formation. Grant read access to explicit data cell filters. Keep source access on a dedicated Lake Formation role and place Athena results in one workgroup and S3 prefix per consumer role. Use distinct role sessions within the lab account as participant identities.

## Consequences

The lab can verify access by row and column against the same source table and can prove that new fields do not become visible automatically. The published route product keeps the fleet identifiers outside the shared schema. The experiment exercises snapshot history independently of the consumer permissions and models inter-account sharing and contract negotiation in the lab guide. [Lab 11](../labs/LAB_11.md)
