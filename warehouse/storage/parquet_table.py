from __future__ import annotations

import io
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

from warehouse.decimal_types import decimal_spec


def _pyarrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except Exception as exc:
        raise RuntimeError("pyarrow is required for parquet read/write") from exc
    return pa, pq


def parquet_bytes(rows: Iterable[dict[str, Any]], columns: list[str], types=None) -> bytes:
    pa, pq = _pyarrow()
    rows = list(rows)
    arrays = {}
    for column in columns:
        values = [row.get(column) for row in rows]
        kind = (types or {}).get(column, "").lower()
        spec = decimal_spec(kind)
        if spec:
            values = [Decimal(str(v)) if v is not None else None for v in values]
            arrays[column] = pa.array(values, type=pa.decimal128(*spec))
        elif kind in ("int", "integer"):
            arrays[column] = pa.array(values, type=pa.int32())
        elif kind in ("double", "float"):
            arrays[column] = pa.array([float(v) if v is not None else None for v in values],
                                      type=pa.float64() if kind == "double" else pa.float32())
        else:
            arrays[column] = values
    table = pa.Table.from_pydict(arrays)
    output = io.BytesIO()
    pq.write_table(table, output, compression="snappy")
    return output.getvalue()


def read_parquet_bytes(payload: bytes) -> list[dict[str, Any]]:
    if not payload:
        return []
    _, pq = _pyarrow()
    return pq.read_table(io.BytesIO(payload)).to_pylist()


def write_local_parquet(path: Path, rows: Iterable[dict[str, Any]], columns: list[str], types=None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_bytes(parquet_bytes(rows, columns, types))
    tmp_path.replace(path)


def read_local_parquet(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return read_parquet_bytes(path.read_bytes())
