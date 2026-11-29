"""Qualification of the stage-4 comparisons from runner and advisor records."""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import date
from typing import Any

from capl.policies import partition_age


def check_decisions(ops: list[dict[str, Any]], decisions: list[dict[str, Any]],
                    policy: str, epsilon: float) -> dict[str, Any]:
    decisions_by_op = defaultdict(list)
    for decision in decisions:
        decisions_by_op[decision["op_id"]].append(decision)
    issues = []
    for op in (r for r in ops if r["controlled"]):
        entries = decisions_by_op.pop(op["op_id"], [])
        if not entries or entries[0]["kind"] != "intent":
            issues.append([op["op_id"], "missing initial decision"])
            continue
        last = entries[-1]
        stop = op.get("started_at") or op.get("finished_at")
        if (last["decision_id"] != op.get("launch_decision_id") or stop is None or last["at"] > stop
                or last["action"] != op.get("decision") or len(entries) - 1 != op["n_deferrals"]
                or any(r["action"] != "delay" for r in entries[:-1])):
            issues.append([op["op_id"], "invalid decision sequence or launch linkage"])
        for i, entry in enumerate(entries):
            features = entry["features"]
            health = features.get("health")
            if (features["n_deferrals"] != i or entry["policy"] != policy
                    or (health and health["available_at"] > entry["at"].timestamp() + 1e-6)):
                issues.append([op["op_id"], "incorrect policy or forward observation"])
            if policy == "explore":
                feasible = [c for c in entry["candidates"] if c["feasible"]]
                run_now = entry["action"] == "run_now"
                expected = epsilon / len(feasible) + ((1 - epsilon) if run_now else 0) if feasible else 0
                p = entry["propensity"]
                if p is None or p <= 0 or not math.isclose(p, expected):
                    issues.append([op["op_id"], "incorrect propensity"])
    issues += [[op_id, "decision without an operation"] for op_id in sorted(decisions_by_op)]
    return {"ok": not issues, "n_decisions": len(decisions), "issues": issues}


def check_p2(ops: list[dict[str, Any]], logical_today: date, age_min: int) -> dict[str, Any]:
    compactions = [r for r in ops if r["controlled"] and r["op_type"] == "rewrite_data"]
    young = sum(partition_age(p, logical_today) < age_min
                for op in compactions for p in op["footprint_requested"])
    launched = [p for op in compactions for p in (op.get("footprint_started") or [])]
    executed = [p for op in compactions for p in (op.get("footprint_executed") or [])]
    too_young = [p for p in launched + executed if partition_age(p, logical_today) < age_min]
    return {"ok": bool(young and executed and not too_young), "young_requested": young,
            "min_age_days": age_min, "partitions_launched": len(launched),
            "partitions_executed": len(executed), "too_young": too_young}
