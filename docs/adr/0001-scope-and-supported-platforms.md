# ADR 0001: Scope and supported platforms

- Status: accepted
- Date: 2026-12-31

## Context

The repository grew as a Hadoop CDC demo: Maxwell, Kafka, Spark, Hive, DolphinScheduler, Kudu, Doris, a Spring Boot admin, and several alert channels. That surface looks like a platform of its own. The intended use is narrower. A company already has Databricks or a Hadoop estate. This project should supply source metadata, CDC rules, layered models, lineage, and quality rules on top of that estate.

UK interview readers need to see a senior data engineer making a scope choice, not a catalogue of every component that was once prototyped.

## Decision

Support two paths only:

- **Databricks:** Unity Catalog tables, Lakeflow declarative pipelines, native AUTO CDC, expectations, Asset Bundles / Jobs.
- **Hadoop:** Parquet/Hive now, Iceberg later, this repository's PySpark merge, DolphinScheduler. Phase 3 adds Doris for realtime queries.

The local Hadoop/Docker stack is the Phase 1 test bed. Databricks Free Edition is the Phase 2 acceptance workspace.

Keep FineBI mapping, DingTalk/WeChat/Feishu alerts, the local Python merge, and the Spring Boot admin in the tree only as experimental or unsupported code. Kudu/Impala is deprecated and will be removed. Doris is experimental until Phase 3, then the supported Hadoop realtime serving layer. See [ADR 0003](0003-realtime-serving.md).

## Consequences

README and roadmap describe two paths. New work should land in core metadata and models, the Hadoop adapter, or the Databricks adapter. Phase 0 does not move experimental code into a separate package, because that would churn imports and CI without changing runtime behaviour.
