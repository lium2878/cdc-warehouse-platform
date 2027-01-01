"""Shared precision and scale for Arrow snapshots and Spark CDC."""
import re


def decimal_spec(type_name):
    name = type_name.strip().lower()
    if not name.startswith("decimal"):
        return None
    match = re.fullmatch(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)", name)
    if match:
        precision, scale = map(int, match.groups())
        if 0 <= scale <= precision <= 38 and precision:
            return precision, scale
    raise ValueError(f"expected explicit decimal(precision,scale), got {type_name}")
