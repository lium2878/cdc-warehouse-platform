# Architecture

```text
MySQL
  -> Maxwell raw binlog
  -> Kafka incremental/bootstrap topics
  -> Spark Streaming
     -> HDFS ods_binlog -> ODS -> DIM/DWD/DWS/DWT/ADS -> FineBI
     -> Kudu -> Impala -> realtime analysis
```

Planned serving split, see [ADR 0003](adr/0003-realtime-serving.md):

- Hadoop batch layers move to Iceberg in phase 3. `partition_publish` remains the interim safeguard for the current directory swap.
- Hadoop realtime queries move to Doris Unique Key tables in phase 3. Kudu/Impala is deprecated and will be removed.
- Databricks phase 2 uses Lakeflow AUTO CDC for the merge, and Lakeflow streaming tables plus Databricks SQL materialized views for realtime serving. The project's own merge engine stays on the Hadoop path.

Control plane:

- task config
- metadata query
- data replay
- delay monitor
- plaintext/sensitive monitor
- special value monitor
- field monitor
- table update monitor

Core modules:

```text
ingestion/maxwell      Maxwell incremental config
ingestion/bootstrap    Maxwell bootstrap/replay entry
streaming/offline_sink Kafka -> HDFS ods_binlog
streaming/realtime_sink Kafka -> Kudu
warehouse/jobs         PySpark ODS merge and layer jobs
warehouse/sql          ods/dim/dwd/dws/dwt/ads SQL
warehouse/scheduler    DolphinScheduler workflow
platform/springboot-admin SpringBoot + Freemarker platform skeleton
```
