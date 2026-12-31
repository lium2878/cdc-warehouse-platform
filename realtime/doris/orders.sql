CREATE TABLE order_state (
  id BIGINT NOT NULL,
  user_id BIGINT,
  order_no STRING,
  pay_amount DECIMAL(18,2),
  order_status STRING,
  ctime STRING,
  utime STRING,
  ver INT NOT NULL,
  event_ts BIGINT NOT NULL,
  event_type VARCHAR(32) NOT NULL,
  event_seq BIGINT NOT NULL
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true",
  "function_column.sequence_col" = "event_seq"
);

CREATE VIEW order_info AS
SELECT id, user_id, order_no, pay_amount, order_status, ctime, utime, ver, event_ts
FROM order_state WHERE event_type <> 'delete';

CREATE ROUTINE LOAD orders_cdc ON order_state
COLUMNS (
  src_db, src_table, event_type, event_ts, id, user_id, order_no,
  pay_amount, order_status, ctime, utime, ver,
  event_seq = CAST(ver AS BIGINT) * 4 +
    CASE event_type WHEN 'delete' THEN 3 WHEN 'update' THEN 2
      WHEN 'insert' THEN 1 WHEN 'bootstrap-insert' THEN 1 ELSE NULL END
),
PRECEDING FILTER src_db = 'trade' AND src_table = 'order_info'
PROPERTIES (
  "format" = "json",
  "jsonpaths" = '["$.database","$.table","$.type","$.ts","$.data.id","$.data.user_id","$.data.order_no","$.data.pay_amount","$.data.order_status","$.data.ctime","$.data.utime","$.data.ver"]',
  "desired_concurrent_number" = "1",
  "max_batch_interval" = "5",
  "max_error_number" = "0",
  "strict_mode" = "true"
)
FROM KAFKA (
  "kafka_broker_list" = "kafka:9092",
  "kafka_topic" = "__TOPIC__",
  "property.kafka_default_offsets" = "OFFSET_BEGINNING"
);
