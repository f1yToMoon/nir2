"""Descriptive audit of the original E2 only. Run at repository root with PYTHONPATH=src."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from itertools import pairwise
from pathlib import Path
from statistics import median

from sklearn.metrics import average_precision_score

from analysis.gate_g2 import WINDOW_S, epoch, load_runs, observations, ops, read_json
from analysis.metrics import WASTED
from capl.features import poisson_probability
from capl.policies import MAINTENANCE

ROOT = Path("results/stage-4")


def collect():
    manifest = json.loads((ROOT / "evidence/manifest.json").read_text())
    runs, _ = load_runs(ROOT / "evidence", ROOT / "replacements.json")
    scores = read_json(ROOT / "analysis", "scores")
    by_id = {s["op_id"]: s for s in scores}
    rows = []
    mismatches = {}
    gaps = defaultdict(list)
    for run in runs:
        if not run.collection:
            continue
        for name in (
            "ops",
            "intents",
            "runs",
            "run_summary",
            "run-result",
            "commit_attempts",
            "commit_events",
            "commit_partitions",
        ):
            file = run.path / f"{name}.json.gz"
            expected = manifest[run.path.name]["files"][file.name]["sha256"]
            if hashlib.sha256(file.read_bytes()).hexdigest() != expected:
                raise ValueError(f"unverified {file}")
        tasks = {i["op_id"]: i["op_key"] for i in read_json(run.path, "intents")}
        attempts = defaultdict(list)
        for attempt in read_json(run.path, "commit_attempts"):
            if not attempt["op_id"] and attempt["writer_class"] != "stream":
                raise ValueError(f"unattributed request in {run.path}")
            attempts[attempt["op_id"]].append(attempt)
        events = read_json(run.path, "commit_events")
        if run.info["policy"] == "P0":
            streams = defaultdict(list)
            for e in events:
                if e["op_class"] == "append" and e["writer_class"] == "stream":
                    streams[e["writer_id"]].append(epoch(e["committed_at"]))
            for stamps in streams.values():
                gaps[run.scenario].extend(b - a for a, b in pairwise(sorted(stamps)))
        history = observations(run.path)
        actions = ops(run)
        losses = sum(a["cpu_ms"] for a in actions if a["outcome"] in WASTED)
        idle = [
            a
            for a in read_json(run.path, "ops")
            if a["controlled"] and a["in_metrics"] and not a["started_at"]
        ]
        if any(a["outcome"] != "noop" for a in idle):
            raise ValueError(f"unexplained non-start {run.path}")
        if losses / 1000 != run.summary["wasted_cpu_s"] or len(actions) + len(idle) != run.summary["n_ops"]:
            raise ValueError(f"cohort mismatch {run.path}")
        for a in actions:
            key = a["op_id"]
            s = by_id[key]
            if s["run_id"] != run.path.name or s["label"] != (a["outcome"] == "data_conflict"):
                raise ValueError(f"journal mismatch {key}")
            if len(attempts[key]) != a["attempts"]:
                mismatches[key] = {
                    "ops": a["attempts"],
                    "statuses": [x["http_status"] for x in attempts[key]],
                    "outcome": a["outcome"],
                    "last_attempt_at": a["last_attempt_at"],
                    "last_received_at": max(x["received_at"] for x in attempts[key]),
                }
            start, end = map(epoch, (a["started_at"], a["finished_at"]))
            visible = {
                event.snapshot_id
                for event in history[a["table_name"]]
                if start - WINDOW_S <= event.committed_at < start
                and event.available_at <= start
                and not event.partitions.isdisjoint(a["footprint_started"])
            }
            directed = set(s["history_snapshot_ids"])
            duration = s["predicted_duration_s"]
            if (
                not directed <= visible
                or s["prior"] != poisson_probability(len(directed), WINDOW_S, duration)
                or s["partitions"] != a["footprint_started"]
                or s["start_at"] != a["started_at"]
            ):
                raise ValueError(f"unmatched history {key}")
            # A broad time coincidence, even without any footprint intersection.
            rewrite = any(
                e["op_class"] in MAINTENANCE and start <= epoch(e["committed_at"]) <= end for e in events
            )
            rows.append(
                dict(
                    s,
                    scenario=run.scenario,
                    seed=run.info["seed"],
                    policy=run.info["policy"],
                    task=tasks[key],
                    lost_ms=a["cpu_ms"] if a["outcome"] in WASTED else 0,
                    attempts=len(attempts[key]),
                    rewrite=rewrite,
                    activity=poisson_probability(len(visible), WINDOW_S, duration),
                )
            )
    if len(rows) != len(scores) or len({r["op_id"] for r in rows}) != 1727:
        raise ValueError("unexpected E2 cohort")
    return rows, mismatches, gaps


def ranking(rows):
    # Diagnostic only. Cross-fit a single frequency by declared task, using the other seed.
    freq = defaultdict(list)
    for r in rows:
        freq[r["seed"], r["task"]].append(r["label"])
    labels = [r["label"] for r in rows]
    if len(set(labels)) < 2:
        return None
    if {r["seed"] for r in rows} != {101, 102}:
        raise ValueError("unexpected E2 seeds")
    other = [freq[102 if r["seed"] == 101 else 101, r["task"]] for r in rows]
    return {
        "n": len(rows),
        "K2": sum(labels),
        "ap_task": float(average_precision_score(labels, [sum(x) / len(x) for x in other])),
        "ap_activity": float(average_precision_score(labels, [r["activity"] for r in rows])),
        "changed_scores": sum(r["prior"] != r["activity"] for r in rows),
        "ap_g2": float(average_precision_score(labels, [r["prior"] for r in rows])),
    }


def losses(rows):
    k2 = [r for r in rows if r["label"]]
    return {
        "n": len(rows),
        "K2": len(k2),
        "wasted_ms": sum(r["lost_ms"] for r in rows),
        "K2_ms": sum(r["lost_ms"] for r in k2),
        "K2_no_attempt": sum(not r["attempts"] for r in k2),
        "K2_no_attempt_ms": sum(r["lost_ms"] for r in k2 if not r["attempts"]),
        "K2_with_rewrite": sum(r["rewrite"] for r in k2),
        "K2_duration_median_s": median(r["actual_duration_s"] for r in k2) if k2 else None,
    }


if __name__ == "__main__":
    data, differences, gaps = collect()
    report = {"attempt_differences": differences}
    for scenario in ["all", "S1", "S2", "S3", "S4", "S5"]:
        sample = [r for r in data if scenario == "all" or r["scenario"] == scenario]
        p0 = [r for r in sample if r["policy"] == "P0"]
        report[scenario] = {
            "stream_intervals": len(gaps[scenario]) if scenario != "all" else None,
            "stream_median_s": median(gaps[scenario]) if gaps[scenario] else None,
            "ranking_all": ranking(sample),
            "ranking_P0": ranking(p0),
            "P0": losses(p0),
            "ranking_P0_tasks": {
                t: ranking([r for r in p0 if r["task"] == t]) for t in sorted({r["task"] for r in p0})
            },
            "P0_tasks": {
                t: losses([r for r in p0 if r["task"] == t]) for t in sorted({r["task"] for r in p0})
            },
        }
    print(json.dumps(report, indent=2))
