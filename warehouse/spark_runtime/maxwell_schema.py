from __future__ import annotations


def maxwell_schema():
    from pyspark.sql.types import IntegerType, LongType, MapType, StringType, StructField, StructType

    return StructType([
        StructField("database", StringType(), False),
        StructField("table", StringType(), False),
        StructField("type", StringType(), False),
        StructField("ts", LongType(), False),
        StructField("position", StringType(), True),
        StructField("xid", LongType(), True),
        StructField("data", MapType(StringType(), StringType()), True),
        StructField("old", MapType(StringType(), StringType()), True)
    ])


def metadata_to_spark_schema(metadata: dict):
    from pyspark.sql.types import DecimalType, DoubleType, IntegerType, LongType, StringType, StructField, StructType
    from warehouse.decimal_types import decimal_spec

    type_map = {
        "bigint": LongType(),
        "int": IntegerType(),
        "double": DoubleType(),
        "float": DoubleType(),
        "string": StringType()
    }
    fields = []
    for column in metadata["columns"]:
        kind = column["type"].lower()
        spec = decimal_spec(kind)
        dtype = DecimalType(*spec) if spec else type_map.get(kind, StringType())
        fields.append(StructField(column["name"], dtype, True))
    fields.append(StructField("dt", StringType(), True))
    return StructType(fields)
