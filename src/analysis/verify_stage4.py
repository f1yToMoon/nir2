"""Independent replay of archived stage-4 diagnostic controls."""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import yaml

from analysis.gate_g2 import COLLECTION, COMPARISON, load_runs, read_json
from capl.debt import maintenance_debt
from runner.batch import expand
from runner.health import validate_health_rows
from runner.history import history_bounds
from runner.invariants import Invariants, Ledger
from runner.stage4_checks import check_decisions


def compare_debt(path: Path) -> list[dict[str, Any]]:
    attempts = read_json(path, "commit_attempts")
    events = read_json(path, "commit_events")
    parts = read_json(path, "commit_partitions")
    health = defaultdict(dict)
    for r in read_json(path, "table_health"):
        health[r["metadata_observed_at"]][r["partition"]] = r
    summary = []
    for op in read_json(path, "ops"):
        if op["op_type"] != "rewrite_data" or op["outcome"] != "committed":
            continue
        sid = op["snapshot_id"]
        commit = next(r for r in events if r["snapshot_id"] == sid)
        start = next(r["forwarded_at"] for r in attempts
                     if r["new_snapshot_id"] == sid and 200 <= r["http_status"] < 300)
        first = max((a for a in health if a < start), default=None)
        last = min((a for a in health if a > commit["committed_at"]), default=None)
        if first is None or last is None:
            continue
        # Include uncertain transitions that overlap the sampling interval.
        changed = {r["new_snapshot_id"] for r in attempts
                   if (r["new_snapshot_id"] and r["new_snapshot_id"] != sid
                       and r["responded_at"] >= first and r["forwarded_at"] <= last
                       and 200 <= r["http_status"] < 300)}
        excluded = {r["partition"] for r in parts if r["snapshot_id"] in changed}
        touched = set(op["footprint_executed"])
        partition_set = (touched - excluded) & health[first].keys() & health[last].keys()
        if not partition_set:
            continue
        run, = read_json(path, "runs")
        target = int(run["params"]["table_properties"]["write.target-file-size-bytes"])
        sample_result = {"op_id": op["op_id"], "snapshot_id": sid,
                         "partition_count": len(partition_set), "touched_count": len(touched)}
        for label, at in (("before", first), ("after", last)):
            rows = [health[at][p] for p in sorted(partition_set)]
            sample_result[label] = {"at": at, "data_files": sum(r["data_files"] for r in rows),
                                    "data_bytes": sum(r["data_bytes"] for r in rows),
                                    **maintenance_debt(rows, target)}
        summary.append(sample_result)
    return summary


class _FrozenJournal:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def query(self, query: str, _params: list[Any]) -> list[dict[str, Any]]:
        if "SELECT snapshot_id, parent_snapshot_id" not in query:
            raise ValueError("snapshot lineage read expected")
        return self.rows


def check_direct(path: Path) -> dict[str, Any]:
    run, = read_json(path, "runs")
    result = read_json(path, "run-result")
    ledger_data = read_json(path, "ledger")
    assert run["params"]["routing"] == "bypass"
    ops = read_json(path, "ops")
    rows = read_json(path, "commit_events")
    commits = read_json(path, "commit_attempts")
    active = [r for r in ops if r["controlled"] and r["outcome"] == "committed"]
    assert active and all(o["attempts"] > 0 and o["footprint_executed"] for o in active)
    assert len(rows) == result["direct_capture"]["snapshots"] > 0
    assert len(commits) == result["direct_capture"]["attempts"] >= len(rows)
    assert all(c["observation_source"] == "direct_capture" for c in commits)
    golden = int(ledger_data["ledger"]["golden_snapshot_id"])
    ledger = Ledger(golden_snapshot_id=golden)
    journal = _FrozenJournal(rows)
    inv = Invariants(None, journal, run["run_id"], ledger_data["table"],
                     ledger_data["n_buckets"], ledger_data["current"])
    before = inv.committed_ops_in_lineage(ledger, ops)
    assert before["ok"] and before["committed_checked"] == len(active)
    removed = active[0]["snapshot_id"]
    journal.rows = [r for r in rows if r["snapshot_id"] != removed]
    after = inv.committed_ops_in_lineage(ledger, ops)
    assert not after["ok"] and after["n_missing"] > 0
    assert str(removed) in after["lineage_error"]
    delays = []
    for source in read_json(path, "stream-sources"):
        for name in source["files"]:
            with gzip.open(path / name, "rt", newline="") as f:
                delays.extend(float(r["committed_at"]) - float(r["generated_at"]) for r in csv.DictReader(f))
    values = np.array(delays)
    assert len(values) == result["stream_freshness"]["n_expected"] > 0
    assert np.isfinite(values).all() and (values >= 0).all()
    p95 = float(np.percentile(values, 95))
    assert abs(p95 - result["stream_freshness"]["p95_s"]) < 1e-9
    hist = history_bounds(golden, [r for r in commits if 200 <= r["http_status"] < 300])
    with gzip.open(path / "direct.jsonl.gz", "rt") as source:
        captured = [json.loads(line) for line in source]
    assert len(captured) == len(commits) and all(r["request_frame"] < r["response_frame"]
                                                for r in captured)
    return {"attempts": len(commits), "snapshots": len(rows), "committed_ops": len(active),
            "history_peak_upper": hist["upper"]["peak_snapshots"], "freshness_p95_s": p95,
            "events": len(delays), "changed_journal": {"removed_snapshot_id": removed, **after}}


def check_series(root: Path, replacements: Path) -> dict[str, Any]:
    manifest = json.loads((root / "manifest.json").read_text())
    verified = 0
    for run_id, run_files in manifest.items():
        for name, file in run_files["files"].items():
            path = root / run_id / name
            with path.open("rb") as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
            assert digest == file["sha256"], path
            verified += 1
    qualified, excluded = load_runs(root, replacements)
    matrix = yaml.safe_load(Path("config/experiments/matrix.yaml").read_text())
    planned = {(series, r["scenario"], r["policy"], r["level"], r["seed"])
               for series in (COMPARISON, COLLECTION) for r in expand(matrix, series)}
    actual = {(r.info["params"]["series"], r.info["scenario"], r.info["policy"],
               r.info["concurrency"], r.info["seed"]) for r in qualified}
    assert actual == planned and len(qualified) == len(planned) == 64
    pair_versions: dict[tuple[str, str, int], set[str]] = defaultdict(set)
    for r in qualified:
        if not r.collection:
            pair_versions[(r.scenario, r.info["concurrency"], r.info["seed"])].add(r.info["git_sha"])
    assert len(pair_versions) == 12 and all(len(versions) == 1 for versions in pair_versions.values())
    result: dict[str, Any] = {"archives": len(manifest), "verified_files": verified,
                              "qualified_runs": len(qualified), "same_version_pairs": len(pair_versions),
                              "excluded_comparisons": len(excluded)}
    max_gap = 0.0
    health_samples = stream_events = decision_count = 0
    exploratory: Counter[str] = Counter()
    parse = datetime.fromisoformat
    for run in qualified:
        path = run.path
        final = read_json(path, "run-result")
        freshness = final["stream_freshness"]
        rows = manifest[path.name]["stream_events"]
        assert freshness["complete"] and rows == freshness["n_samples"] == freshness["n_expected"], path
        stream_events += rows
        meta = read_json(path, "table_meta")
        for row in meta:
            for key in ("at", "sample_started_at", "metadata_observed_at"):
                row[key] = parse(row[key])
        commits = read_json(path, "commit_attempts")
        mutations = [{**c, "forwarded_at": parse(c["forwarded_at"])} for c in commits
                     if c["http_status"] is not None and 200 <= c["http_status"] < 300
                     and c["new_snapshot_id"] is not None]
        coverage = validate_health_rows(meta, mutations, parse(final["t0"]), parse(final["t_end"]), 30)
        assert coverage["ok"] and coverage["samples"] == final["health"]["samples"], path
        health_samples += coverage["samples"]
        max_gap = max(max_gap, coverage["max_gap_s"])
        ops = read_json(path, "ops")
        for op in ops:
            for key in ("started_at", "finished_at"):
                if op[key] is not None:
                    op[key] = parse(op[key])
        decisions = sorted(read_json(path, "decisions"), key=lambda d: d["at"])
        for d in decisions:
            d["at"] = parse(d["at"])
        policy = run.info["policy"]
        checked = check_decisions(ops, decisions, policy, epsilon=0.5)
        assert checked["ok"] and checked["n_decisions"] == final["decisions"]["n_decisions"], path
        decision_count += len(decisions)
        if policy == "explore":
            exploratory.update(d["action"] for d in decisions)
    assert exploratory and exploratory["run_now"] and exploratory["delay"]
    return {**result, "stream_events": stream_events, "health_samples": health_samples,
            "max_ready_gap_s": max_gap, "decisions": decision_count, "explore_actions": dict(exploratory)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--run", type=Path)
    source.add_argument("--evidence", type=Path)
    ap.add_argument("--replacements", type=Path)
    ap.add_argument("--direct", action="store_true")
    args = ap.parse_args()
    if args.evidence:
        if args.replacements is None:
            ap.error("--evidence requires --replacements")
        data = {"series": check_series(args.evidence, args.replacements)}
    else:
        data = {"maintenance_debt_controls": compare_debt(args.run)}
        if args.direct:
            data["direct_control"] = check_direct(args.run)
    print(json.dumps(data, indent=2, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
