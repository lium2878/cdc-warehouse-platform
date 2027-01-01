"""DataFrame rules shared by file and catalog backends. No filesystem or session ownership."""
from warehouse.binlog_position import PATTERN, parse_position
from warehouse.decimal_types import decimal_spec
from warehouse.spark_runtime.maxwell_schema import maxwell_schema


def _spark_type(type_name: str) -> str:
    normalized = type_name.lower()
    if normalized in {"bigint", "long"}:
        return "bigint"
    if normalized in {"int", "integer"}:
        return "int"
    spec = decimal_spec(normalized)
    if spec:
        return f"decimal({spec[0]},{spec[1]})"
    if normalized in {"double", "float"}:
        return normalized
    return "string"


def after_snapshot(events, position):
    from pyspark.sql.functions import col, regexp_extract

    prefix, sequence, offset = parse_position(position)
    changes = events.where(~col("type").eqNullSafe("bootstrap-insert"))
    raw = col("position")
    file_no = regexp_extract(raw, PATTERN, 2).cast("long")
    start = regexp_extract(raw, PATTERN, 3).cast("long")
    invalid = (raw.isNull() | ~raw.rlike(PATTERN) | (regexp_extract(raw, PATTERN, 1) != prefix)
               | (file_no < 1) | (start < 4))
    if changes.where(invalid).take(1):
        raise ValueError("missing, invalid or incompatible Maxwell position")
    # SHOW MASTER STATUS points to the start of the next event.
    return changes.where((file_no > sequence) | ((file_no == sequence) & (start >= offset)))


def column_types_for(metadata):
    return {c["name"]: _spark_type(c["type"]) for c in metadata["columns"]}


def invalid_keys_for(metadata):
    from pyspark.sql.functions import col

    invalid = col(metadata["version_column"]).cast("long").isNull()
    for key in metadata["primary_keys"]:
        invalid = invalid | col(key).isNull()
    return invalid


def prepare_changes(raw, metadata, resources, position=None):
    from pyspark.sql.functions import col, date_format, from_json, lit, to_date, when

    column_types = column_types_for(metadata)
    columns = list(column_types)
    partition_column = metadata["partition_column"]
    events = raw.select(from_json(col("raw_json"), maxwell_schema(), {"mode": "FAILFAST"}).alias("event")).select("event.*")
    if position is not None:
        events = after_snapshot(events, position)
    # Spark casts can round excess fractional digits or return NULL on overflow.
    bad_decimal = lit(False)
    for name, kind in column_types.items():
        spec = decimal_spec(kind)
        if spec:
            value = col("data").getItem(name)
            pattern = rf"^[+-]?[0-9]+(?:\.[0-9]{{0,{spec[1]}}}0*)?$"
            bad_decimal = bad_decimal | (value.isNotNull() & (
                ~value.rlike(pattern) | value.cast(kind).isNull()))
    binlog_rows = events.select(
        when(col("type").isin("insert", "bootstrap-insert"), lit(1))
        .when(col("type") == "update", lit(2))
        .when(col("type") == "delete", lit(3))
        .alias("binlog_type"),
        *[col("data").getItem(column).cast(column_types[column]).alias(column) for column in columns],
        col("data").getItem(partition_column).substr(1, 10).alias("dt"),
        bad_decimal.alias("_invalid_decimal")
    )

    invalid = col("binlog_type").isNull() | col("dt").isNull() | to_date("dt").isNull()
    invalid = invalid | (date_format(to_date("dt"), "yyyy-MM-dd") != col("dt"))
    invalid = invalid | invalid_keys_for(metadata)
    binlog_rows = binlog_rows.cache()
    resources.callback(binlog_rows.unpersist)
    if binlog_rows.where(invalid).take(1):
        raise ValueError("invalid CDC event type, partition, primary key or version")
    if any(decimal_spec(t) for t in column_types.values()) and binlog_rows.where("_invalid_decimal").take(1):
        raise ValueError("invalid decimal value, scale or precision in CDC event")
    return binlog_rows.drop("_invalid_decimal")


def latest_by_key(candidates, metadata):
    from pyspark.sql.functions import col, row_number
    from pyspark.sql.window import Window

    version = col(metadata["version_column"]).cast("long")
    window = Window.partitionBy(*metadata["primary_keys"]).orderBy(version.desc(), col("binlog_type").desc())
    return candidates.withColumn("rn", row_number().over(window)).where("rn = 1").drop("rn")
