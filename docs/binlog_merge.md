# Binlog Merge

ODS snapshot is rebuilt from new binlog plus old ODS partitions touched by those
binlog events.

Algorithm:

```text
1. Check delay gate. Merge can start only when table sync progress reaches threshold.
2. Read new ods_binlog rows in process window.
3. Parse Maxwell JSON into business columns.
4. Find affected business dt by partition column, usually ctime.
5. Read old ODS rows from affected dt partitions.
6. union all new binlog rows and old ODS rows.
7. partition by primary key.
8. order by version desc, binlog_type desc.
9. keep row_number = 1.
10. exclude deletes from live rows; keep key/version markers in _deleted.
```

Tie breaker:

```text
insert/bootstrap-insert = 1
update                  = 2
delete                  = 3
```

## Recovery

Single writer per table, local filesystem or HDFS only. No concurrent bootstrap, backfill or layer reads during publication. The two directory renames do not provide reader isolation.

1. Stop competing writers and downstream readers. Identify the interrupted **event day** from scheduler logs. Preserve the full table including hidden files, and the input event partitions. CSV extracts lack deletion markers.
2. Rerun that day first: `MERGE_SOURCE=trade.order_info bash deploy/run_job.sh daily-merge 2026-07-02` (replace source and date). The daily gate still applies. If a day has no input partition or the gate blocks, the merge is not entered and recovery has not run.
3. Before reading ODS, the writer rolls back `_pending_<run>`. Old versions are restored from `old_<date>`, including tombstones. A `new_<date>` marker means the partition did not exist before publication. Renaming the journal to `_committed_<run>` commits the batch; only cleanup remains. Unpublished staging directories are discarded.
4. A single legacy `_previous_<date>_<run>` can restore a missing partition. Ambiguous backups require manual inspection. Do not delete hidden directories to bypass an error.
5. Reconcile keys, versions, tombstones and amounts before resuming dependent jobs. Recovery does not automatically replay missed event days or rebuild downstream history.

## Kafka partition gate

Committed offsets come from the Spark sink checkpoint. Earliest and end offsets come from Kafka. At the start of the daily job the broker end offset of every partition is frozen once. The job waits, up to `DELAY_GATE_WAIT_SECONDS`, until each committed offset is at least that frozen target. Later writes do not move the target. A committed offset below the earliest retained offset, a committed offset above the current end offset, or any partition-set mismatch fails immediately.

After that wait, the job reads the Spark file-sink commit log. Every committed parquet file must still exist. A table with no partition for the day is a confirmed zero-change day only when that commit log exists and lists no file for the table and day. A missing commit log, or a committed file that is gone, fails the job before any table is published.

The default business zone is `Europe/London`. The lake records that zone in `_business_timezone`. An empty `ods_binlog` directory created by initialization is not historical data. An existing lake partitioned in `Asia/Shanghai` must keep `BUSINESS_TIMEZONE=Asia/Shanghai` and write that marker before the next ingest. To move to London, rebuild the binlog and ODS partitions, then write `_business_timezone` with `Europe/London`. A missing or different marker is refused, so an upgrade cannot mix zones.

Opt-in Kafka acceptance:

```bash
docker compose -f docker/docker-compose.yml up -d zookeeper kafka
RUN_KAFKA_GATE=1 python3 scripts/smoke_kafka_partition_gate.py
```

The script creates one UUID topic and deletes only that topic.

## HDFS SIGKILL acceptance

Opt-in. Start the repo HDFS services, then run:

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml up -d hdfs-namenode hdfs-datanode
RUN_HDFS_RECOVERY=1 python3 scripts/smoke_hdfs_publish_recovery.py
```

The script requires `RUN_HDFS_RECOVERY=1`, including in worker processes. It creates one UUID directory under `hdfs://hdfs-namenode:8020/warehouse/hdfs_recovery_test` and deletes only that directory after checking the owner marker. It does not delete the test root or any other warehouse path.

Fault injection uses `unittest.mock.patch` in the acceptance subprocess only. Production publication code does not read a test switch. The kill points are: after `_pending` is created, after an old partition is moved into pending and before its stage directory is published, midway through a multi-partition swap, after `_committed`, and after a partial delete inside `_committed`. After an explicit `recover` and before the merge is rerun, an uncommitted publish must match the pre-publish snapshot, a committed publish must match the post-publish snapshot, and `_pending`, `_committed` and `_stage` directories must be gone. The same check runs after recovery is interrupted. Only then is the merge rerun and compared with the uninterrupted baseline for primary keys, versions, delete markers and amounts. This suite is not in default CI because it needs Docker HDFS.
