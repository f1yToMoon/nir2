"""Commit history available when a decision or operation start is observed."""
from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

from capl.conflicts import ConflictContext, ConflictMatrix


@dataclass(frozen=True)
class CommitObservation:
    snapshot_id: int
    committed_at: float
    available_at: float
    op_class: str
    partitions: frozenset[str]


def recent_conflicts(
    matrix: ConflictMatrix, pending: ConflictContext, partitions: Iterable[str],
    observations: Iterable[CommitObservation], at: float, window_s: float,
) -> dict[int, frozenset[str]]:
    """Approximate file and predicate overlap using the planned partition footprint."""
    relevant = matrix.competitors(pending)
    footprint = frozenset(partitions)
    result: dict[int, frozenset[str]] = {}
    for event in observations:
        if (event.op_class in relevant and at - window_s <= event.committed_at < at
                and event.available_at <= at):
            overlap = footprint & event.partitions
            if overlap:
                result[event.snapshot_id] = result.get(event.snapshot_id, frozenset()) | overlap
    return result


def poisson_probability(commits: int, window_s: float, duration_s: float) -> float:
    return -math.expm1(-commits * duration_s / window_s)
