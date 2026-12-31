"""Declarative fact and dimension Spark models. Storage and publication belong to the caller."""
import json
import re
from pathlib import Path


def _keys(obj, required, optional=()):
    if not isinstance(obj, dict) or not set(required) <= obj.keys() <= set(required).union(optional):
        raise ValueError(f"expected keys {required}, optional {optional}; got {obj!r}")


def _references(names, available):
    if not isinstance(names, list) or not names or not all(isinstance(n, str) and n in available for n in names):
        raise ValueError(f"invalid model column references: {names!r}")
    if len(set(names)) != len(names):
        raise ValueError(f"duplicate columns: {names}")


def _identifier(value):
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value)


def _validate_transforms(transforms, columns):
    if not isinstance(transforms, dict):
        raise ValueError("transform must map columns to operations")
    for name, operation in transforms.items():
        if name not in columns or operation not in ("upper_trim", "decimal_18_2", "trim", "month"):
            raise ValueError(f"invalid transform: {name}={operation}")


def dimension_specs(config):
    _keys(config, ["dwd", "dws", "ads"], ["dimensions"])
    dims = config.get("dimensions", {})
    if not isinstance(dims, dict):
        raise ValueError("dimensions must be a mapping")
    for alias, spec in dims.items():
        _keys(spec, ["source", "key", "fact_key", "select"], ["transform"])
        source = spec["source"]
        if not _identifier(alias) or not isinstance(source, str) or not re.fullmatch(
                r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", source):
            raise ValueError(f"invalid dimension: {alias}")
    return dims


def validate_model(config, columns, dimension_columns=None):
    names = {c.lower() for c in columns}
    enriched = list(columns)
    for alias, spec in dimension_specs(config).items():
        source = spec["source"]
        available = (dimension_columns or {}).get(source)
        if not available:
            raise ValueError(f"missing dimension: {source}")
        _references([spec["fact_key"]], columns)
        _references([spec["key"]], available)
        selected = spec["select"]
        if not isinstance(selected, dict) or not selected:
            raise ValueError(f"{alias} requires selected columns")
        for output, field in selected.items():
            _references([field], available)
            if not _identifier(output) or output.lower() in names or output.lower() == spec["key"].lower():
                raise ValueError(f"invalid or duplicate dimension output: {output}")
            names.add(output.lower())
            enriched.append(output)
        _validate_transforms(spec.get("transform", {}), selected)
    columns = enriched
    detail = config["dwd"]
    _keys(detail, [], ["transform", "not_null", "unique", "non_negative"])
    _validate_transforms(detail.get("transform", {}), columns)
    for rule in ("not_null", "unique", "non_negative"):
        if rule in detail:
            _references(detail[rule], columns)

    for layer in ("dws", "ads"):
        spec = config[layer]
        _keys(spec, ["group_by", "metrics"], ["where"])
        groups = spec["group_by"]
        _references(groups, columns)
        filters = spec.get("where", {})
        if not isinstance(filters, dict):
            raise ValueError("where must map columns to literal values")
        for name, value in filters.items():
            if name not in columns or not isinstance(value, (str, int, float)):
                raise ValueError(f"invalid filter: {name}")
        metrics = spec["metrics"]
        if not isinstance(metrics, dict) or not metrics:
            raise ValueError(f"{layer} requires metrics")
        outputs = {name.lower() for name in groups}
        for name, metric in metrics.items():
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) or name.lower() in outputs:
                raise ValueError(f"invalid or duplicate metric: {name}")
            outputs.add(name.lower())
            _keys(metric, ["op", "column"])
            _references([metric["column"]], columns)
            if metric["op"] not in ("sum", "count", "min", "max", "avg", "count_distinct"):
                raise ValueError(f"unsupported metric operation: {metric['op']}")
        columns = groups + list(metrics)


def _transform(frame, spec):
    from pyspark.sql import functions as F

    operations = {"month": lambda c: F.date_format(F.to_date(c), "yyyy-MM"),
                  "trim": F.trim, "upper_trim": lambda c: F.upper(F.trim(c)),
                  "decimal_18_2": lambda c: c.cast("decimal(18,2)")}
    for name, op in spec.get("transform", {}).items():
        frame = frame.withColumn(name, operations[op](F.col(name)))
    return frame


def _dimension(frame, spec):
    from pyspark.sql import functions as F

    key = spec["key"]
    dim = frame.select(key, *[F.col(field).alias(name) for name, field in spec["select"].items()])
    # Validate cardinality before joining so a duplicate cannot multiply fact amounts.
    grouped = dim.groupBy(F.col(key).alias("dim_key")).count()
    if grouped.where("dim_key IS NULL OR count > 1").take(1):
        raise ValueError(f"null or duplicate dimension key: {spec['source']}.{key}")
    return _transform(dim, spec)


def _detail(frame, spec):
    from pyspark.sql import functions as F

    frame = _transform(frame, spec)
    checks = {f"not_null:{name}": F.col(name).isNull() for name in spec.get("not_null", [])}
    checks.update({f"non_negative:{name}": F.col(name) < 0 for name in spec.get("non_negative", [])})
    if checks:
        counts = frame.agg(*[F.count(F.when(test, 1)).alias(key) for key, test in checks.items()]).first()
        failures = {key: counts[key] for key in checks if counts[key]}
        if failures:
            raise ValueError(f"DWD quality failed: {failures}")
    keys = spec.get("unique")
    if keys and frame.groupBy(*keys).agg(F.count("*").alias("__rows")).where("__rows > 1").take(1):
        raise ValueError(f"DWD quality failed: duplicate key {keys}")
    return frame


def _aggregate(frame, spec):
    from pyspark.sql import functions as F

    operations = {"sum": F.sum, "count": F.count, "min": F.min, "max": F.max,
                  "avg": F.avg, "count_distinct": F.countDistinct}
    for name, value in spec.get("where", {}).items():
        frame = frame.where(F.col(name) == F.lit(value))
    metrics = [operations[m["op"]](F.col(m["column"])).alias(name)
               for name, m in spec["metrics"].items()]
    return frame.groupBy(*spec["group_by"]).agg(*metrics)


def build_layers(source, model_path, *, dimensions=None):
    """Validate the full chain before executing quality checks. Return lazy DataFrames."""
    config = json.loads(Path(model_path).read_text(encoding="utf-8"))
    dimensions = dimensions or {}
    validate_model(config, source.columns, {name: df.columns for name, df in dimensions.items()})
    layers = {}
    fact = source
    for alias, spec in config.get("dimensions", {}).items():
        frame = dimensions[spec["source"]]
        left, right = spec["fact_key"], spec["key"]
        if source.schema[left].dataType != frame.schema[right].dataType:
            raise ValueError(f"dimension key type mismatch: {left} and {alias}.{right}")
        dim = _dimension(frame, spec)
        layers["dim_" + alias] = dim
        fact = fact.join(dim, fact[left] == dim[right], "left").select(
            *[fact[c] for c in fact.columns], *[dim[c] for c in spec["select"]])
    detail = _detail(fact, config["dwd"])
    summary = _aggregate(detail, config["dws"])
    return {**layers, "dwd": detail, "dws": summary, "ads": _aggregate(summary, config["ads"])}
