"""Directional K2 rules from the empirical conflict matrix."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class ConflictContext:
    op_class: str
    isolation: str = "serializable"
    format_version: int = 2
    rewrite_use_starting_sequence_number: bool = True


@dataclass(frozen=True)
class _Rule:
    committed: frozenset[str]
    conditions: dict[str, str | int | bool]


def _classes(value: str | list[str]) -> frozenset[str]:
    return frozenset([value] if isinstance(value, str) else value)


class ConflictMatrix:
    def __init__(self, path: Path) -> None:
        matrix = yaml.safe_load(path.read_text(encoding="utf-8"))
        self._k2: dict[str, list[_Rule]] = {}
        for row in matrix["rules"]:
            if row["outcome"] != "K2":
                continue
            rule = _Rule(_classes(row["committed"]), row.get("when", {}))
            for pending in _classes(row["pending"]):
                self._k2.setdefault(pending, []).append(rule)

    def competitors(self, pending: ConflictContext) -> frozenset[str]:
        return frozenset(
            other for rule in self._k2.get(pending.op_class, [])
            if all(getattr(pending, key) == value for key, value in rule.conditions.items())
            for other in rule.committed
        )
