"""Maintenance debt from one completed table-health observation."""
from __future__ import annotations

from collections.abc import Iterable, Mapping

ONE_MIB = 2**20
MIN_COMPACTION_FILES = 5


def maintenance_debt(
    rows: Iterable[Mapping[str, int]], target_bytes: int,
) -> dict[str, float | None]:
    """Compute the selected metric and the three reference ratios on the same rows."""
    total = excess = eligible = nonempty = very_small = small = 0
    for row in rows:
        files = row["data_files"]
        if not files:
            continue
        target_files = max(1, (row["data_bytes"] + target_bytes - 1) // target_bytes)
        excess += max(files - target_files, 0)
        eligible += files >= MIN_COMPACTION_FILES
        nonempty += 1
        total += files
        very_small += row["sub_mib_files"]
        small += row["small_files"]
    return {
        "excess_data_file_share": excess / total if total else None,
        "partitions_ge_5_share": eligible / nonempty if nonempty else None,
        "sub_mib_file_share": very_small / total if total else None,
        "small_file_ratio": small / total if total else None,
    }
