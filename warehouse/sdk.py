"""One table per plan. Backends own IO; callers own sessions and input windows."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

from warehouse.metadata_loader import load_table_metadata


@dataclass(frozen=True)
class TablePlan:
    metadata: Path
    database: str
    table: str
    primary_keys: tuple[str, ...]
    version_column: str
    partition_column: str
    columns: tuple[tuple[str, str], ...]

    @classmethod
    def load(cls, path):
        path = Path(path).resolve()
        meta = load_table_metadata(path)
        return cls(path, meta["source_database"], meta["source_table"],
                   tuple(meta["primary_keys"]), meta["version_column"], meta["partition_column"],
                   tuple((c["name"], c["type"]) for c in meta["columns"]))

    @property
    def partition_path(self):
        return f"db={self.database}/table={self.table}"

    def describe_model(self, config):
        from metadata.lineage.field_lineage import model_lineage
        from warehouse.model import dimension_specs, validate_model

        columns = [name for name, _ in self.columns] + ["dt"]
        schemas = {}
        for spec in dimension_specs(config).values():
            source = spec["source"]
            dim = self.load(self.metadata.with_name(source + ".json"))
            if source != f"{dim.database}.{dim.table}":
                raise ValueError(f"wrong dimension metadata for {source}")
            schemas[source] = [name for name, _ in dim.columns] + ["dt"]
        validate_model(config, columns, schemas)
        return model_lineage(config, f"{self.database}.{self.table}", columns)

    def merge_days(self, spark, lake_root, days, *, audit_root=None, backup_root=None):
        from warehouse.storage.spark_backends import ParquetLake
        return self.run(ParquetLake(spark, lake_root, audit_root, backup_root), days)

    def run(self, backend, days):
        """Execute ordered, distinct event days via backend.merge_day(plan, day)."""
        if self != self.load(self.metadata):
            raise ValueError("table metadata changed since planning")
        ordered = sorted({date.fromisoformat(day).isoformat() for day in days})
        if not ordered:
            raise ValueError("no event days to merge")
        for day in ordered:
            backend.merge_day(self, day)
        return ordered


def main():
    import argparse
    from dataclasses import asdict
    import json

    parser = argparse.ArgumentParser(description="Validate and preview a CDC table plan without starting Spark")
    parser.add_argument("metadata")
    parser.add_argument("--model", help="Validate DWD/DWS/ADS references against this ODS schema")
    args = parser.parse_args()
    plan = TablePlan.load(args.metadata)
    preview = asdict(plan)
    if args.model:
        config = json.loads(Path(args.model).read_text(encoding="utf-8"))
        preview["lineage"] = plan.describe_model(config)
        preview["model"] = config
    print(json.dumps(preview, indent=2, default=str))


if __name__ == "__main__":
    main()
