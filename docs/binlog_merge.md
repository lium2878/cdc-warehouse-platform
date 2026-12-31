# Binlog Merge

The supported Hadoop merge is the PySpark job in `warehouse/jobs/pyspark_ods_merge.py`. Daily runs go through `scripts/spark_sql_ods_merge_daily.py` and `deploy/run_job.sh daily-merge`.

ODS snapshot partitions are rebuilt from the event-day binlog plus the current rows and delete markers in every business-date partition those events touch.

```text
1. Check the delay gate.
2. Read committed ods_binlog rows for the process day.
3. Parse Maxwell JSON into business columns.
4. Find affected business dates from the partition column, usually ctime.
5. Read old ODS rows and `_deleted` markers from those partitions.
6. Union new events with old rows and markers.
7. Partition by primary key.
8. Order by version desc, then binlog_type desc.
9. Keep row_number = 1.
10. Publish live rows. Keep delete winners as tombstones.
```

Tie breaker:

```text
insert/bootstrap-insert = 1
update                  = 2
delete                  = 3
```

A later event with a lower version must not resurrect a deleted key. That is why tombstones stay with the snapshot.

Unsupported merge paths:

- `warehouse/jobs/merge_ods_snapshot.py` drops deleted rows and does not keep tombstones.
- The old Hive SQL merge read a `content` column that the Parquet binlog tables do not have. Those SQL files are removed.

Databricks should not reuse this directory-swap publisher. The planned path is Lakeflow AUTO CDC sequenced by the version column. See [ADR 0002](adr/0002-merge-strategy.md).
