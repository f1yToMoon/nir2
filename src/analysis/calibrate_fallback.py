"""Fit duration and CPU coefficients on E2 seed 101 and validate on seed 102."""
from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import numpy as np
from scipy.optimize import nnls

from analysis.gate_g2 import LABELS, epoch, load_runs, ops, read_analytic
from capl.config import AnalyticConfig, DurationCoefficients


def calibrate(runs: list[Any], baseline: AnalyticConfig) -> dict[str, Any]:
    coeff = baseline.model_copy(deep=True)
    by_seed = defaultdict(lambda: defaultdict(list))
    excluded: Counter[str] = Counter()
    for run in runs:
        if not run.collection:
            continue
        for r in ops(run):
            if r["outcome"] not in LABELS:
                excluded[r["outcome"]] += 1
                continue
            if not r["bytes_est"] or not (r["cost_detail"] or {}).get("complete"):
                excluded["estimate_or_cost_unavailable"] += 1
                continue
            duration = epoch(r["finished_at"]) - epoch(r["started_at"])
            if duration < 0:
                raise ValueError(f"negative duration: {r['op_id']}")
            by_seed[run.info["seed"]][r["op_type"]].append(
                (r["bytes_est"] / 2**30, duration, r["cpu_ms"] / 1000))

    def errors(duration: np.ndarray, cpu: np.ndarray) -> dict[str, float]:
        return {"duration_mae_s": float(np.mean(duration)),
                "duration_median_ae_s": float(np.median(duration)),
                "cpu_mae_s": float(np.mean(cpu)), "cpu_median_ae_s": float(np.median(cpu))}

    details = {}
    for op in sorted(baseline.duration_fallback.keys() | by_seed[101].keys() | by_seed[102].keys()):
        train, test = by_seed[101][op], by_seed[102][op]
        fitted = len(train) >= 10 and len({row[0] for row in train}) >= 2
        if fitted:
            x, duration, cpu = np.array(train).T
            a, b = nnls(np.column_stack([np.ones_like(x), x]), duration)[0]
            (slope,), _ = nnls(x[:, None], cpu)
            coeff.duration_fallback[op] = DurationCoefficients(a_s=float(a), b_s_per_gb=float(b))
            coeff.cost_fallback_cpu_s_per_gb[op] = float(slope)
        detail = {"train_n": len(train), "test_n": len(test), "fitted": fitted}
        if test:
            x, duration, cpu = np.array(test).T
            for name, model in (("baseline", baseline), ("updated", coeff)):
                pred = np.array([model.estimate(op, round(gib * 2**30)) for gib in x])
                detail[name] = errors(np.abs(duration - pred[:, 0]), np.abs(cpu - pred[:, 1]))
        details[op] = detail
    return {"fit_seed": 101, "validation_seed": 102, "excluded": dict(excluded), "classes": details,
            **coeff.model_dump(include={"duration_fallback", "cost_fallback_cpu_s_per_gb"})}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--reference-config", required=True, type=Path)
    parser.add_argument("--replacements", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    runs, excluded = load_runs(args.evidence, args.replacements)
    result = calibrate(runs, read_analytic(args.reference_config))
    result["excluded_runs"] = excluded
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
