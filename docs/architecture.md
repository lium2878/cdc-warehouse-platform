# Architecture

This repository is a metadata-driven layer on top of an existing platform.

Supported directions:

1. **Databricks.** Metadata describes sources, CDC keys, quality rules, and models. The platform runs ingest, AUTO CDC, expectations, Unity Catalog, and Jobs. Pipeline generation is Phase 2.
2. **Hadoop.** The same metadata drives Maxwell/Kafka ingest, this repository's PySpark tombstone merge, Hive tables, and DolphinScheduler. Phase 3 adds Iceberg for batch layers and Doris for realtime queries.

```text
MySQL CDC
  -> metadata: keys, version, partition, quality, models
  -> Hadoop: Kafka -> Parquet ods_binlog -> PySpark tombstone merge -> warehouse tables
  -> Databricks (planned): bronze events -> AUTO CDC silver -> gold models in Unity Catalog
```

## Supported Hadoop modules

```text
ingestion/bootstrap     MySQL snapshot bootstrap
streaming/offline_sink  Kafka -> Parquet ods_binlog
warehouse/jobs          PySpark ODS merge and current layer jobs
warehouse/sdk.py        Table plan preview and merge dispatch
warehouse/model.py      JSON models, quality checks, lineage inputs
warehouse/scheduler     DolphinScheduler workflow for the Hadoop daily path
```

## Realtime serving

Databricks realtime stays on the platform: Lakeflow streaming tables, AUTO CDC, Databricks SQL, and materialized views.

Hadoop realtime serving is Apache Doris in Phase 3. The current Doris lab is experimental. Kudu/Impala is deprecated and will be removed.

## Unsupported, experimental, or deprecated

```text
streaming/realtime_sink   Deprecated Kudu writer
realtime/kudu, realtime/impala   Deprecated
realtime/doris            Experimental until Phase 3
platform/springboot-admin Experimental local admin
warehouse/jobs/merge_ods_snapshot.py  Local Python merge without tombstones
```

See [ADR 0001](adr/0001-scope-and-supported-platforms.md), [ADR 0002](adr/0002-merge-strategy.md), and [ADR 0003](adr/0003-realtime-serving.md).
