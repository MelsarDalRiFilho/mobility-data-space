# ADR 0008 — Conditional publication of incremental snapshots

**Status:** Accepted in Lab 10.

Pin inputs with manifest hashes. Rebuild only affected UTC dates from immutable Bronze objects and write each attempt to a separate prefix. Keep one checkpoint that references the current versions of the affected Silver partitions and Gold facts. Compare ETags at publication time to detect concurrent changes. Resume a completed candidate after an orchestration failure without starting a second Glue job.
