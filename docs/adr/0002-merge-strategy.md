# ADR 0002: Merge strategy

- Status: accepted
- Date: 2026-12-31

## Context

CDC must turn inserts, updates, and deletes into a current-state table. Late or replayed events must not resurrect a deleted row or overwrite a newer version. Databricks already provides AUTO CDC sequenced by a version column. Hadoop does not. This repository already has a PySpark merge that ranks by primary key, version, and operation priority, and that keeps delete tombstones.

A second Hadoop merge path existed as Hive SQL over a `content` column. The lake tables store Maxwell payloads in `raw_json`, so that SQL is not a valid merge engine.

## Decision

- **Hadoop:** keep this repository's tombstone merge. Rank by version, then delete > update > insert. Persist delete winners so a later older update cannot restore the row. Phase 1 makes that the only supported Hadoop semantics and adds a crash guard around leftover publish directories. Phase 3 replaces the directory swap with Iceberg `MERGE INTO`, still using the same ranking rules.
- **Databricks:** do not port the Hadoop merge engine. Generate Lakeflow pipelines that use native AUTO CDC, sequenced by the metadata version column. Quality rules become expectations. Tables live in Unity Catalog.

The local Python merge is unsupported because it drops deletes and keeps no tombstones.

## Consequences

Onboarding must not emit Hive SQL merge jobs. Daily Hadoop merge stays on `deploy/run_job.sh daily-merge`. Databricks work in Phase 2 is pipeline generation, not a second copy of `pyspark_ods_merge.py`.
