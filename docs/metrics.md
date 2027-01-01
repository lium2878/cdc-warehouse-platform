# Metrics

## Trade dashboard

The UK order example reports paid sales, not gross bookings. DWD retains all
live orders including refunds. DWS includes only rows with
`upper(trim(order_status)) = 'PAID'`, matching the UK JSON model. The date is
the order creation date, not the refund or ingestion date.

- `gmv` and `pay_user_cnt`: paid amount and distinct paying users that day.
- `total_gmv` and `total_user_cnt`: cumulative paid amount and distinct paying users.
- `avg_order_per_user`: cumulative paid order count divided by cumulative paying users.
  With no payments, amounts and counts are zero and the average is null.

The single-writer Parquet merge publishes a hidden `_needs_order_layers` file
with each affected order partition. The layers job recomputes orders from the
earliest requested or marked day through the latest requested or published
DWT/ADS day. Historical corrections restate past results. Other domains run
only for the requested day. Markers for future dates remain pending.

After failure, rerun `bash deploy/run_job.sh layers YYYY-MM-DD` for the same
day. Markers clear only after all writes succeed. Do not run concurrent merges
or expose partially rewritten dashboards during recovery. Restore missing ODS
inputs or rebuild a missing DWT seed before retrying.

## comment_batch_total

Source:

```text
dwt.dwt_comment_batch_topic_td.total_batch_cnt
```

Definition:

```text
Total comment batch count accumulated to current business date.
```

## comment_batch_priority_total

Source:

```text
dwt.dwt_comment_batch_topic_td.priority_batch_cnt
```

Definition:

```text
Total priority comment batch count accumulated to current business date.
```
