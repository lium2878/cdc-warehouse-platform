from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from warehouse.spark_runtime.session import create_spark

DEFAULT_HDFS_ROOT = "hdfs://localhost:8020/warehouse"


def _apply_sensitive_rules(parsed, rules_path: str | None):
    if not rules_path:
        return parsed
    path = Path(rules_path)
    if not path.exists():
        raise FileNotFoundError(f"sensitive rules not found: {path}")
    rules = json.loads(path.read_text(encoding="utf-8"))
    if not rules.get("columns"):
        return parsed

    from pyspark.sql.functions import col, udf
    from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType
    from streaming.common.sensitive_masker import mask_event

    result_schema = StructType([
        StructField("data", MapType(StringType(), StringType()), True),
        StructField("hits", ArrayType(StringType()), True),
    ])

    def mask(data):
        masked, hits = mask_event({"data": data or {}}, rules)
        return masked["data"], hits

    masked = parsed.withColumn("_mask", udf(mask, result_schema)(col("data")))
    return (
        masked.withColumn("data", col("_mask.data"))
        .withColumn("sensitive_hits", col("_mask.hits"))
        .drop("_mask")
    )


def event_day():
    from pyspark.sql.functions import col, from_unixtime

    return from_unixtime(col("ts"), "yyyy-MM-dd")


def binlog_frame(parsed):
    from pyspark.sql.functions import col, struct, to_json

    return (
        parsed
        .withColumn("dt", event_day())
        .select(
            col("database").alias("database_name"),
            col("table").alias("table_name"),
            col("type"),
            col("ts"),
            col("xid"),
            to_json(struct(*[col(name) for name in parsed.columns])).alias("raw_json"),
            to_json(col("data")).alias("data_json"),
            to_json(col("old")).alias("old_json"),
            col("database").alias("db"),
            col("table"),
            col("dt"),
        )
    )

def run_local_file_batch(
    topic_file: str,
    output_root: str,
    master: str = "local[2]",
    sensitive_rules: str | None = "metadata/rules/sensitive_columns.json",
    spark=None,
) -> None:
    from pyspark.sql.functions import col, from_json
    from warehouse.spark_runtime.maxwell_schema import maxwell_schema

    from warehouse.business_time import bind_lake_timezone
    bind_lake_timezone(output_root)
    owned = spark is None
    spark = spark or create_spark("cdc-offline-local-file", master)
    try:
        raw = spark.read.text(topic_file)
        parsed = raw.select(from_json(col("value"), maxwell_schema()).alias("event")).select("event.*")
        parsed = _apply_sensitive_rules(parsed, sensitive_rules)
        out = binlog_frame(parsed)
        out.write.mode("append").partitionBy("db", "table", "dt").parquet(f"{output_root}/ods_binlog")
    finally:
        if owned:
            spark.stop()


def track_committed_files(spark, output_root, checkpoint, progress_root, trigger_seconds=None,
                         bootstrap_servers=None, topic=None):
    """Read the file sink's commit log, never a separate Kafka offset stream."""
    from pyspark.sql.functions import max as spark_max
    from warehouse.jobs.delay_gate import write_progress
    from warehouse.kafka_offsets import partition_snapshot

    def update_progress(batch, batch_id):
        rows = (batch.where("type IN ('insert','update','delete') AND ts IS NOT NULL")
                .groupBy("database_name", "table_name")
                .agg(spark_max("ts").alias("ts"))
                .withColumn("dt", event_day()).collect())
        partitions = None
        if bootstrap_servers and topic:
            partitions = partition_snapshot(checkpoint, bootstrap_servers, topic)
        for row in rows:
            write_progress(progress_root, row.database_name, row.table_name, row.ts, row.dt, partitions)
        if rows:
            print(f"[committed-progress] batch={batch_id} tables={len(rows)}", flush=True)

    # Spark decides whether to use the commit log at first discovery.
    log = spark._jvm.org.apache.hadoop.fs.Path(f"{output_root}/ods_binlog/_spark_metadata")
    if not log.getFileSystem(spark._jsc.hadoopConfiguration()).mkdirs(log):
        raise IOError(f"cannot initialize file sink commit log: {log}")
    source = (spark.readStream.schema("database_name STRING, table_name STRING, type STRING, ts BIGINT, db STRING, table STRING, dt STRING")
              .option("maxFilesPerTrigger", 500)
              .parquet(f"{output_root}/ods_binlog"))
    writer = (source.writeStream.foreachBatch(update_progress)
              .option("checkpointLocation", f"{checkpoint.rstrip('/')}/committed-progress-v2"))
    if trigger_seconds:
        writer = writer.trigger(processingTime=f"{trigger_seconds} seconds")
    return writer.start()


def run_kafka_stream(
    bootstrap_servers: str,
    topic: str,
    output_root: str,
    checkpoint: str,
    master: str = "local[2]",
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int | None = None,
    fail_on_data_loss: bool = True,
    bad_records_path: str | None = None,
    trigger_seconds: int | None = None,
    sensitive_rules: str | None = "metadata/rules/sensitive_columns.json",
    sensitive_alert_path: str | None = None,
    progress_root: str | None = None,
) -> None:
    from pyspark.sql.functions import col, current_timestamp, from_json, size
    from warehouse.spark_runtime.maxwell_schema import maxwell_schema

    from warehouse.business_time import bind_lake_timezone
    bind_lake_timezone(output_root)
    spark = create_spark("cdc-offline-kafka-stream", master)
    from warehouse.kafka_offsets import latest_committed_offsets, partition_snapshot, require_no_retention_gap
    if latest_committed_offsets(checkpoint, topic) is not None:
        require_no_retention_gap(partition_snapshot(checkpoint, bootstrap_servers, topic), topic)
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", str(fail_on_data_loss).lower())
    )
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    kafka_df = reader.load()
    parsed = (
        kafka_df
        .selectExpr("CAST(value AS STRING) AS value")
        .select(col("value"), from_json(col("value"), maxwell_schema()).alias("event"))
    )
    if bad_records_path:
        bad_records = (
            parsed
            .where(col("event").isNull())
            .select(col("value"), current_timestamp().alias("created_at"))
        )
        bad_records.writeStream.format("json").option("path", bad_records_path).option(
            "checkpointLocation", f"{checkpoint.rstrip('/')}/bad_records"
        ).outputMode("append").start()

    parsed = parsed.where(col("event").isNotNull()).select("event.*")
    parsed = _apply_sensitive_rules(parsed, sensitive_rules)
    if sensitive_alert_path and "sensitive_hits" in parsed.columns:
        (
            parsed.where(size(col("sensitive_hits")) > 0)
            .select("database", "table", "ts", "sensitive_hits")
            .writeStream.format("json")
            .option("path", sensitive_alert_path)
            .option("checkpointLocation", f"{checkpoint.rstrip('/')}/sensitive_alerts")
            .outputMode("append")
            .start()
        )
    events = binlog_frame(parsed)
    writer = (
        events.writeStream
        .format("parquet")
        .option("path", f"{output_root}/ods_binlog")
        .option("checkpointLocation", checkpoint)
        .partitionBy("db", "table", "dt")
        .outputMode("append")
    )
    if trigger_seconds:
        writer = writer.trigger(processingTime=f"{trigger_seconds} seconds")
    writer.start()
    if progress_root:
        track_committed_files(spark, output_root, checkpoint, progress_root, trigger_seconds,
                              bootstrap_servers, topic)
    spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description="Sink Maxwell CDC events to HDFS ods_binlog.")
    subparsers = parser.add_subparsers(dest="mode", required=False)

    local = subparsers.add_parser("local", help="Read a local JSONL file once.")
    local.add_argument("topic_file", nargs="?", default="data/kafka/cdc.incremental.binlog.jsonl")
    local.add_argument("output_root", nargs="?", default=DEFAULT_HDFS_ROOT)
    local.add_argument("--master", default="local[2]")
    local.add_argument("--sensitive-rules", default="metadata/rules/sensitive_columns.json")

    kafka = subparsers.add_parser("kafka", help="Run Structured Streaming from Kafka.")
    kafka.add_argument("bootstrap_servers")
    kafka.add_argument("topic")
    kafka.add_argument("output_root")
    kafka.add_argument("checkpoint")
    kafka.add_argument("--master", default="local[2]")
    kafka.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    kafka.add_argument("--max-offsets-per-trigger", type=int, default=None)
    kafka.add_argument("--fail-on-data-loss", action="store_true", help=argparse.SUPPRESS)
    kafka.add_argument("--bad-records-path", default=None)
    kafka.add_argument("--trigger-seconds", type=int, default=None)
    kafka.add_argument("--sensitive-rules", default="metadata/rules/sensitive_columns.json")
    kafka.add_argument("--sensitive-alert-path", default=None)
    kafka.add_argument("--progress-root", default=None)

    args = parser.parse_args()
    mode = args.mode or "local"
    if mode == "local":
        run_local_file_batch(args.topic_file, args.output_root, args.master, args.sensitive_rules)
        return
    if mode == "kafka":
        run_kafka_stream(
            args.bootstrap_servers,
            args.topic,
            args.output_root,
            args.checkpoint,
            args.master,
            args.starting_offsets,
            args.max_offsets_per_trigger,
            True,
            args.bad_records_path,
            args.trigger_seconds,
            args.sensitive_rules,
            args.sensitive_alert_path,
            args.progress_root,
        )
        return
    raise SystemExit(f"unknown mode: {mode}")


if __name__ == "__main__":
    main()
