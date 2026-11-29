"""Independent replay of archived stage-4 diagnostic controls."""
from __future__ import annotations

import argparse
import csv
import gzip
import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np

from analysis.gate_g2 import read_json
from capl.debt import maintenance_debt
from runner.history import history_bounds
from runner.invariants import Invariants, Ledger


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


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run", type=Path, required=True)
    ap.add_argument("--direct", action="store_true")
    args = ap.parse_args()
    data = {"maintenance_debt_controls": compare_debt(args.run)}
    if args.direct:
        data["direct_control"] = check_direct(args.run)
    print(json.dumps(data, indent=2, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
