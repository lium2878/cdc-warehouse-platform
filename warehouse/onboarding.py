from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from warehouse.metadata_loader import validate_metadata
from warehouse.generator.render_hive_ddl import render_ods_binlog_ddl, render_ods_ddl


def table_code(database: str, table: str) -> str:
    return f"{database}_{table}"


def build_table_metadata(
    dba_metadata: dict[str, Any],
    primary_keys: list[str],
    version_column: str,
    partition_column: str
) -> dict[str, Any]:
    database = dba_metadata["source_database"]
    table = dba_metadata["source_table"]
    code = table_code(database, table)
    return validate_metadata({
        "source_database": database,
        "source_table": table,
        "ods_binlog_table": f"ods_binlog_{code}_di",
        "ods_table": f"ods_{code}_dic",
        "primary_keys": [key.strip() for key in primary_keys],
        "version_column": version_column,
        "partition_column": partition_column,
        "columns": dba_metadata["columns"]
    })


def onboard_table(
    dba_metadata_path: Path,
    output_root: Path,
    primary_keys: list[str],
    version_column: str,
    partition_column: str
) -> dict[str, Path]:
    dba_metadata = json.loads(dba_metadata_path.read_text(encoding="utf-8"))
    metadata = build_table_metadata(dba_metadata, primary_keys, version_column, partition_column)
    qualified_name = f"{metadata['source_database']}.{metadata['source_table']}"

    metadata_path = output_root / "metadata/tables" / f"{qualified_name}.json"
    ods_binlog_ddl_path = output_root / "warehouse/sql/ods_binlog/ddl" / f"{metadata['ods_binlog_table']}.sql"
    ods_ddl_path = output_root / "warehouse/sql/ods/ddl" / f"{metadata['ods_table']}.sql"

    for path in [metadata_path, ods_binlog_ddl_path, ods_ddl_path]:
        path.parent.mkdir(parents=True, exist_ok=True)

    metadata_path.write_text(json.dumps(metadata, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    ods_binlog_ddl_path.write_text(render_ods_binlog_ddl(metadata), encoding="utf-8")
    ods_ddl_path.write_text(render_ods_ddl(metadata), encoding="utf-8")

    return {
        "metadata": metadata_path,
        "ods_binlog_ddl": ods_binlog_ddl_path,
        "ods_ddl": ods_ddl_path,
    }
