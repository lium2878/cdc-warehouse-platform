# Architecture

This repository is a metadata-driven layer on top of an existing platform.

Supported directions:

1. **Databricks.** Metadata describes sources, CDC keys, quality rules, and models. The platform runs ingest, AUTO CDC, expectations, Unity Catalog, and Jobs. Pipeline generation is Phase 2.
2. **Hadoop.** The same metadata drives Maxwell/Kafka ingest, this repository's PySpark tombstone merge, Hive tables, and DolphinScheduler.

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

## Unsupported or experimental

These directories are not part of the supported product:

```text
streaming/realtime_sink   Kudu writer
realtime/                 Kudu, Impala, Doris labs
platform/springboot-admin Experimental local admin
warehouse/jobs/merge_ods_snapshot.py  Local Python merge without tombstones
```

See [ADR 0001](adr/0001-scope-and-supported-platforms.md) and [ADR 0002](adr/0002-merge-strategy.md).
