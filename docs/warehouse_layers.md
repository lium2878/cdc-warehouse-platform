# Warehouse Layers

```text
ods_binlog: Parquet CDC event table with raw_json/data_json/old_json
ods:        MySQL-like current snapshot
dim:        shared dimensions
dwd:        detail fact layer
dws:        subject aggregation layer
dwt:        topic wide table layer
ads:        application/report layer
```

Local HDFS simulation:

```text
data/lake/ods_binlog/db=.../table=.../dt=.../part-00000.parquet
data/lake/ods/db=.../table=.../dt=.../part-00000.parquet
```

Docker HDFS:

```text
hdfs://localhost:8020/warehouse/ods_binlog
hdfs://localhost:8020/warehouse/ods
hdfs://localhost:8020/warehouse/dim
hdfs://localhost:8020/warehouse/dwd
hdfs://localhost:8020/warehouse/dws
hdfs://localhost:8020/warehouse/dwt
hdfs://localhost:8020/warehouse/ads
```

Hive databases:

```text
ods_binlog, ods, dim, dwd, dws, dwt, ads
```

Modeling path:

```text
ods snapshot
  -> dim shared dimensions
  -> dwd detail facts, cleaning, degenerate dimensions
  -> dws daily subject summaries
  -> dwt topic wide tables
  -> ads report tables
```

## Order model rollout

The daily job defaults to `sql`. Run the following against a stable lake after
ODS merge, without concurrent writers. Set `LAKE_ROOT` to the local or HDFS root.

```bash
ORDER_LAYER_MODE=compare bash deploy/run_job.sh layers 2026-07-02
ORDER_LAYER_MODE=model bash deploy/run_job.sh layers 2026-07-02
```

- `compare` is read-only. It checks SQL against [uk_orders.json](../metadata/models/uk_orders.json)
  for every day in the order refresh window. It compares names, types and row
  multiplicity in both directions for order detail, per-user summaries and daily
  GMV/paying users. A mismatch fails the job. No partitions are written and
  pending refresh markers are not consumed. Do not schedule this as the publisher.
- `model` publishes to the existing paths. The JSON model validates order keys,
  required fields and amounts. It normalizes status for aggregation while retaining
  the raw status in published detail. No payments produces zero daily metrics.
  The user join still reads the current day's user partition, not an SCD2 history.
- Both publication modes use the same DWT and cumulative ADS SQL. Those shared
  calculations are not independently reconciled by `compare`. Comments and
  dimensions remain SQL. To switch back, run `ORDER_LAYER_MODE=sql` from the
  earliest affected date and reconcile the rebuilt results.

This path uses the existing Spark model executor on Parquet directories. It
does not require a dbt project, a SQL endpoint or a second model definition.
