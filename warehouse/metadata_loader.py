from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any


REQUIRED_KEYS = {
    "source_database",
    "source_table",
    "primary_keys",
    "version_column",
    "partition_column",
    "columns",
}


def load_table_metadata(path: str | Path) -> dict[str, Any]:
    metadata_path = Path(path)
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    return validate_metadata(metadata)


def validate_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(metadata, dict):
        raise ValueError("expected a table metadata object")
    missing = sorted(REQUIRED_KEYS - set(metadata))
    if missing:
        raise ValueError(f"missing table metadata: {missing}")
    columns = metadata["columns"]
    keys = metadata["primary_keys"]
    if not isinstance(columns, list) or not columns or not isinstance(keys, list) or not keys:
        raise ValueError("columns and primary_keys must be non-empty lists")
    names = []
    for column in columns:
        if not isinstance(column, dict) or not isinstance(column.get("type"), str) or not column["type"].strip():
            raise ValueError(f"invalid column definition: {column}")
        names.append(column.get("name"))
    references = keys + [metadata["version_column"], metadata["partition_column"]]
    for name in names + references + [metadata["source_database"], metadata["source_table"]]:
        if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", name):
            raise ValueError(f"invalid metadata identifier: {name!r}")
    normalized = {name.lower() for name in names}
    if len(normalized) != len(names) or normalized.intersection({"dt", "rn", "binlog_type"}):
        raise ValueError("duplicate or reserved column name")
    if len(set(keys)) != len(keys) or metadata["version_column"] in keys:
        raise ValueError("primary keys must be distinct from each other and the version column")
    unknown = set(references) - set(names)
    if unknown:
        raise ValueError(f"unknown column references: {sorted(unknown)}")
    return metadata


def data_columns(metadata: dict[str, Any]) -> list[str]:
    return [column["name"] for column in metadata["columns"]]
