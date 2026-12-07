# ADR 0006 — Manifest-scoped Silver batch

**Status:** Accepted in Lab 08.

Use the Bronze manifest to pin the exact content and registry snapshot. Process one bounded batch per run and write to a unique Silver and quarantine prefix. Resolve retransmissions by ingestion timestamp and source order. Quarantine differing valid payloads that share an event ID. Register verified Parquet partitions explicitly and preserve batches for investigation or replay. Use Snappy and compact the small lab batch to one file per event date. Incremental publication and convergence across batches are deferred to Lab 10.
