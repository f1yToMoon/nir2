"""Reconcile corrected G2 decision and attempt telemetry against the archived inputs."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime
from json import dumps, loads
from pathlib import Path
from statistics import fmean

from analysis.gate_g2 import Run, epoch, observations, read_json, start_phase
from runner.stage4_checks import check_decisions, check_p2

EVIDENCE = Path("results/stage-4/corrected/evidence")
SCORES = Path("results/stage-4/corrected/analysis")


def main() -> None:
    manifest = loads((EVIDENCE / "manifest.json").read_text())
    scores_by_run: dict[str, list[dict]] = {}
    for score in read_json(SCORES, "scores"):
        scores_by_run.setdefault(score["run_id"], []).append(score)

    totals: Counter[str] = Counter()
    mismatches = []
    p1_retries = {}
    s4_attempts = {}
    clocks = {}
    attempt_sources: Counter[str] = Counter()
    for rid in sorted(manifest):
        path = EVIDENCE / rid
        run, = read_json(path, "runs")
        summary, = read_json(path, "run_summary")
        ops = read_json(path, "ops")
        decisions = read_json(path, "decisions")
        requests = read_json(path, "commit_attempts")
        attempt_sources.update(str(x["observation_source"]) for x in requests)
        if run["params"]["routing"] != "proxy" or run["policy_params"]:
            raise ValueError(f"{rid}: unexpected routing or policy overrides")
        attempts = Counter(x["op_id"] for x in requests if x["op_id"])
        conflicts = Counter(x["op_id"] for x in requests if x["op_id"] and x["http_status"] == 409)
        clocks[rid] = (run["started_at"], run["finished_at"])
        journal = {entry.snapshot_id: entry for entries in observations(path).values() for entry in entries}
        for d in decisions:
            d["at"] = datetime.fromisoformat(d["at"])
            at = d["at"].timestamp()
            used = d["features"]["conflict_snapshot_ids"]
            if any(journal[s].committed_at >= at or journal[s].available_at > at for s in used):
                raise ValueError(f"{rid}: forward observation in decision {d['decision_id']}")
            totals.update(decision_history_references=len(used))
        decisions.sort(key=lambda decision: (decision["at"], decision["decision_id"]))
        timed_ops = []
        for op in ops:
            row = op.copy()
            for key in ("started_at", "finished_at"):
                if row[key]:
                    row[key] = datetime.fromisoformat(row[key])
            timed_ops.append(row)
        check = check_decisions(timed_ops, decisions, run["policy"], 0.5)
        if not check["ok"]:
            raise ValueError(f"{rid}: {check}")
        totals.update(decisions=len(decisions), ops=len(ops), controlled=sum(v["controlled"] for v in ops))
        for op in ops:
            if (n := attempts[op["op_id"]]) != op["attempts"]:
                mismatches.append({"run": rid, "op_id": op["op_id"], "outcome": op["outcome"],
                                   "in_metrics": op["in_metrics"], "ops_attempts": op["attempts"],
                                   "journal_attempts": n})
        if run["policy"] == "P2":
            age = date.fromisoformat(run["params"]["scenario"]["table"]["logical_today"])
            check = check_p2(ops, age, 2)
            if not check["ok"]:
                raise ValueError(f"{rid}: {check}")
            totals.update(p2_runs=1, **{k: check[k] for k in ("young_requested", "partitions_executed")})
        if run["scenario"].startswith("S4_"):
            prop = int(run["params"]["table_properties"]["commit.retry.num-retries"])
            if prop != (10 if run["policy"] == "P1" else 4):
                raise ValueError(f"{rid}: expected native retry setting, got {prop}")
            p1_retries[rid] = prop
            trial = [o for o in ops if o["controlled"] and o["in_metrics"]]
            row = s4_attempts.setdefault(run["policy"], {"max_attempts": 0, "http_409": 0,
                                                        "committed_after_409": 0, "k2_after_409": 0})
            row["max_attempts"] = max([row["max_attempts"], *(attempts[o["op_id"]] for o in trial)])
            for o in trial:
                n409 = conflicts[o["op_id"]]
                row["http_409"] += n409
                row["committed_after_409"] += bool(n409) and o["outcome"] == "committed"
                row["k2_after_409"] += bool(n409) and o["outcome"] == "data_conflict"
        if run["policy"] != "P0":
            continue
        by_op = {op["op_id"]: op for op in ops}
        archive = Run(path, run, summary)
        cohort = [op for op in ops if op["controlled"] and op["in_metrics"]]
        totals.update(p0_intents=len(cohort), p0_k2=sum(op["outcome"] == "data_conflict" for op in cohort),
                      p0_load_starts=sum(start_phase(archive, op["started_at"]) == "load" for op in cohort))
        for score in scores_by_run.pop(rid):
            start = epoch(score["start_at"])
            op = by_op[score["op_id"]]
            if epoch(op["started_at"]) != start or score["label"] != (op["outcome"] == "data_conflict"):
                raise ValueError(f"{rid}: incorrect start or outcome in {score['op_id']}")
            snapshots = score["history_snapshot_ids"]
            if any(not start - 120 <= journal[s].committed_at < start or journal[s].available_at > start
                   for s in snapshots):
                raise ValueError(f"{rid}: forward observation in {score['op_id']}")
            phase = start_phase(archive, op["started_at"])
            if phase != score["start_phase"]:
                raise ValueError(f"{rid}: incorrect start phase in {score['op_id']}")
            totals.update(scores=1, observations=len(snapshots), scored_with_history=bool(snapshots),
                          scores_in_load=phase == "load")
    if (len(manifest) != 45 or scores_by_run or not totals["observations"]
            or not totals["decision_history_references"] or totals["p2_runs"] != 5):
        raise ValueError("unexpected archive coverage")
    pairs = loads((SCORES / "metrics.json").read_text())["comparison"]["pairs"]["P0_minus_P4"]
    split = next(r for r in pairs if r["scenario"] == "S4" and r["seed"] == 105)
    ends = clocks[split["P0"]["run_id"]][1]
    starts = clocks[split["P4"]["run_id"]][0]
    sensitivity = {"p0_finished_at": ends, "p4_started_at": starts, "gap_s": epoch(starts) - epoch(ends)}
    for scenario in ("S2", "S4"):
        block = [r for r in pairs if r["scenario"] == scenario]
        sensitivity[scenario] = {
            "all": fmean(r["difference"] for r in block),
            "without_seed_105": fmean(r["difference"] for r in block if r["seed"] != 105),
        }
    print(dumps({"counts": totals, "s4_retries": p1_retries, "s4_attempts": s4_attempts,
                 "pause_sensitivity": sensitivity, "attempt_sources": attempt_sources,
                 "attempt_mismatches": mismatches}, indent=2))


if __name__ == "__main__":
    main()
