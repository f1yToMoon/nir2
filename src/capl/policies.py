"""Launch actions independent of HTTP and Spark."""
from __future__ import annotations

import hashlib
import random
from collections import Counter
from dataclasses import dataclass
from datetime import date
from typing import Literal

from capl.config import PolicySettings

PolicyName = Literal["P0", "P1", "P2", "P3", "P4", "explore"]
ActionName = Literal["run_now", "delay", "narrow", "skip"]
MAINTENANCE = frozenset({"rewrite_data", "rewrite_deletes"})


@dataclass(frozen=True)
class Action:
    name: ActionName
    partitions: tuple[str, ...]
    delay_s: float = 0


@dataclass(frozen=True)
class Context:
    op_id: str
    op_type: str
    partitions: tuple[str, ...]
    narrowable: bool
    logical_today: date
    now: float
    run_started_at: float
    sla_deadline: float | None
    deferrals: int
    debt: float | None
    conflicts: dict[int, frozenset[str]]
    seed: int

    @property
    def maintenance(self) -> bool:
        return self.op_type in MAINTENANCE


@dataclass(frozen=True)
class Choice:
    action: Action
    candidates: tuple[Action, ...]
    reason: str
    propensity: float | None = None


def partition_age(partition: str, logical_today: date) -> int:
    day, sep, _ = partition.partition("/")
    if not sep or not day.startswith("dt="):
        raise ValueError(f"partition has no dt field: {partition}")
    return (logical_today - date.fromisoformat(day[3:])).days


def static_action(
    policy: PolicyName, op_type: str, parts: tuple[str, ...], narrowable: bool,
    logical_today: date, cfg: PolicySettings,
) -> Action:
    if policy != "P2" or not narrowable or op_type not in MAINTENANCE:
        return Action("run_now", parts)
    kept = tuple(p for p in parts if partition_age(p, logical_today) >= cfg.static.min_partition_age_days)
    if not kept:
        return Action("skip", ())
    return Action("run_now" if kept == parts else "narrow", kept)


def decide(policy: PolicyName, ctx: Context, cfg: PolicySettings) -> Choice:
    run_now = Action("run_now", ctx.partitions)
    can_narrow = ctx.maintenance and ctx.narrowable
    can_delay = (
        ctx.sla_deadline is not None and ctx.deferrals < cfg.max_deferrals
        and (not ctx.maintenance or (ctx.debt is not None and ctx.debt <= cfg.debt.max))
    )

    def delay_allowed(seconds: float) -> bool:
        return bool(can_delay and ctx.sla_deadline is not None and seconds > 0
                    and ctx.now + seconds <= ctx.sla_deadline)

    counts = Counter(p for parts in ctx.conflicts.values() for p in parts)
    action, reason = run_now, "run_now"
    if policy == "P2":
        action = static_action(policy, ctx.op_type, ctx.partitions, can_narrow, ctx.logical_today, cfg)
        reason = "partition_age"
    elif policy == "P3" and ctx.maintenance:
        phase = (ctx.now - ctx.run_started_at) % cfg.window.window_period_s
        wait = cfg.window.window_period_s - phase
        if phase >= cfg.window.window_length_s and delay_allowed(wait):
            action, reason = Action("delay", ctx.partitions, wait), "maintenance_window"
    elif policy == "P4" and counts:
        unaffected = tuple(p for p in ctx.partitions if p not in counts)
        if can_narrow and unaffected:
            action, reason = Action("narrow", unaffected), "recent_conflict"
        elif delay_allowed(cfg.reactive.recent_window_s):
            action, reason = Action("delay", ctx.partitions, cfg.reactive.recent_window_s), "recent_conflict"
    elif policy == "explore":
        candidates = [run_now]
        for wait in sorted(set(cfg.delay_grid_s)):
            if delay_allowed(wait):
                candidates.append(Action("delay", ctx.partitions, wait))
        if can_narrow and len(ctx.partitions) > 1:
            # A reproducible, nonempty subset ranked by observed conflict frequency.
            best = set(sorted(ctx.partitions, key=lambda p: (counts[p], p))[:len(ctx.partitions) // 2])
            candidates.append(Action("narrow", tuple(p for p in ctx.partitions if p in best)))
        key = f"{ctx.seed}:{ctx.op_id}:{ctx.deferrals}".encode()
        rng = random.Random(int.from_bytes(hashlib.sha256(key).digest(), "big"))
        epsilon = cfg.explore.epsilon
        action = rng.choice(candidates) if rng.random() < epsilon else run_now
        propensity = epsilon / len(candidates) + (1 - epsilon if action == run_now else 0)
        return Choice(action, tuple(candidates), "epsilon_greedy", propensity)
    return Choice(action, (action,), reason)
