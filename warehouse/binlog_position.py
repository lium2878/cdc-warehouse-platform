"""Maxwell file offsets for a single MySQL binlog lineage."""
import re

MARKER = "_snapshot_position"
PATTERN = r"^([A-Za-z0-9_.-]+)\.([0-9]{1,10}):([0-9]{1,18})$"


def parse_position(value):
    match = re.fullmatch(PATTERN, value)
    if not match or int(match[2]) < 1 or int(match[3]) < 4:
        raise ValueError(f"invalid MySQL binlog position: {value!r}")
    return match[1], int(match[2]), int(match[3])
