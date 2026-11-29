"""Compute G2 from archived run summaries, operations and proxy observations."""
from __future__ import annotations

import argparse
import gzip
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from statistics import fmean
from typing import Any

import numpy as np
import yaml
from sklearn.metrics import average_precision_score, precision_recall_curve

from capl.config import AnalyticConfig
from capl.conflicts import ConflictContext, ConflictMatrix
from capl.features import CommitObservation, poisson_probability, recent_conflicts

BOOTSTRAPS = 2000
WINDOW_S = 120
COLLECTION = "stage4_E2_first_half"
COMPARISON = "stage4_E3_preliminary"
LABELS = {"committed": 0, "retry_exhausted": 0, "data_conflict": 1}


def read_json(path: Path, name: str) -> Any:
    with gzip.open(path / f"{name}.json.gz", "rt") as source:
        return json.load(source)


def read_analytic(path: Path) -> AnalyticConfig:
    return AnalyticConfig.model_validate(yaml.safe_load(path.read_text())["analytic"])


def epoch(value: str) -> float:
    return datetime.fromisoformat(value).timestamp()


@dataclass(frozen=True)
class Run:
    path: Path
    info: dict[str, Any]
    summary: dict[str, Any]

    @property
    def scenario(self) -> str:
        return str(self.info["scenario"]).split("_", 1)[0]

    @property
    def collection(self) -> bool:
        return self.info["params"]["series"] == COLLECTION


def load_runs(root: Path, replacements: Path | None = None) -> tuple[list[Run], dict[str, str]]:
    manifest = json.loads((root / "manifest.json").read_text())
    retired = json.loads(replacements.read_text()) if replacements is not None else {}
    qualified, excluded = [], {}
    for run_id in sorted(manifest):
        path = root / run_id
        if run_id in retired:
            replacement = retired[run_id]
            excluded[run_id] = f"{replacement['reason']} → {replacement['replacement']}"
            continue
        run, = read_json(path, "runs")
        if run["params"]["series"] not in (COLLECTION, COMPARISON):
            continue
        result = read_json(path, "run-result")
        if not (result["validation"]["ok"] and run["invariants_ok"]):
            excluded[run_id] = "validation or invariant failure"
            continue
        summary, = read_json(path, "run_summary")
        qualified.append(Run(path, run, summary))
    keys = [(r.info["params"]["series"], r.scenario, r.info["policy"],
             r.info["concurrency"], r.info["seed"]) for r in qualified]
    if len(set(keys)) != len(keys):
        raise ValueError("multiple qualified runs for the same series cell")
    return qualified, excluded


def ops(run: Run) -> list[dict[str, Any]]:
    return [r for r in read_json(run.path, "ops")
            if r["controlled"] and r["in_metrics"] and r["started_at"] is not None]


def observations(path: Path) -> dict[str, list[CommitObservation]]:
    parts = defaultdict(set)
    for r in read_json(path, "commit_partitions"):
        parts[(r["table_name"], r["snapshot_id"])].add(r["partition"])
    out = defaultdict(list)
    for r in read_json(path, "commit_events"):
        if r["enriched_at"] is None:
            raise ValueError(f"missing availability timestamp in {path.name}: {r['snapshot_id']}")
        footprint = parts[(r["table_name"], r["snapshot_id"])]
        if len(footprint) != r["n_partitions"]:
            raise ValueError(f"incomplete footprint in {path.name}: {r['snapshot_id']}")
        out[r["table_name"]].append(CommitObservation(
            r["snapshot_id"], epoch(r["committed_at"]), epoch(r["enriched_at"]),
            r["op_class"], frozenset(footprint),
        ))
    return out


def score_run(run: Run, rows: list[dict[str, Any]], reference: AnalyticConfig,
              matrix: ConflictMatrix) -> list[dict[str, Any]]:
    streams = observations(run.path)
    version = run.info["params"]["scenario"]["table"]["format_version"]
    output = []
    for r in rows:
        if r["outcome"] not in LABELS:
            continue
        if r["footprint_started"] is None or r["bytes_est"] is None:
            raise ValueError(f"missing pre-launch data for {r['op_id']}")
        start = epoch(r["started_at"])
        op_type = r["op_type"]
        op_class = "overwrite_opts" if op_type == "overwrite" and r["isolation"] else op_type
        history = recent_conflicts(
            matrix, ConflictContext(op_class, r["isolation"] or "serializable", version),
            r["footprint_started"], streams.get(r["table_name"], ()), start, WINDOW_S,
        )
        duration, _ = reference.estimate(op_type, r["bytes_est"])
        actual_duration = epoch(r["finished_at"]) - start
        if actual_duration < 0:
            raise ValueError(f"negative duration of {r['op_id']}")
        output.append({
            "op_id": r["op_id"], "run_id": run.info["run_id"], "label": LABELS[r["outcome"]],
            "start_at": r["started_at"], "partitions": r["footprint_started"], "bytes_est": r["bytes_est"],
            "predicted_duration_s": duration, "actual_duration_s": actual_duration,
            "history_snapshot_ids": sorted(history),
            "prior": poisson_probability(len(history), WINDOW_S, duration),
            "retrospective": poisson_probability(len(history), WINDOW_S, actual_duration),
            "p4": int(bool(history)),
        })
    return output


def interval(values: Sequence[float]) -> list[float] | None:
    if not values:
        return None
    return np.percentile(values, [2.5, 97.5]).tolist()


def bootstrap(values: Sequence[Any], statistic: Callable[[list[Any]], float]) -> list[float] | None:
    if len(values) < 2:
        return None
    rng = np.random.default_rng(4)
    return interval([statistic([values[i] for i in indexes])
                     for indexes in rng.integers(0, len(values), (BOOTSTRAPS, len(values)))])


def significance(runs: list[Run]) -> dict[str, Any]:
    groups = defaultdict(list)
    for run in runs:
        if run.info["policy"] == "P0" and run.summary["detail"]["controlled_cpu_s"] > 0:
            groups[(run.scenario, run.info["concurrency"])].append(
                (run.summary["wasted_cpu_s"], run.summary["detail"]["controlled_cpu_s"]))

    def share(rows: list[tuple[float, float]]) -> float:
        return sum(r[0] for r in rows) / sum(r[1] for r in rows)

    cells = [{"scenario": s, "concurrency": c, "n_runs": len(values),
              "wasted_share": share(values), "ci95": bootstrap(values, share)}
             for (s, c), values in sorted(groups.items())]
    threshold = sorted({r["scenario"] for r in cells
                        if r["wasted_share"] >= 0.10 and r["ci95"] is not None})
    return {"met": len(threshold) >= 3, "at_threshold": threshold, "cells": cells}


def comparability(runs: list[Run]) -> dict[str, Any]:
    cells = defaultdict(dict)
    for r in runs:
        if not r.collection:
            cells[(r.scenario, r.info["concurrency"], r.info["seed"])][r.info["policy"]] = r
    grouped = defaultdict(lambda: defaultdict(list))
    pairs = []
    keys = ("wasted_cpu_s", "goodput_commits_per_min", "debt_mean", "debt_max", "delay_p95_s",
            "sla_violations", "n_ops", "n_k2", "n_k1_fail")
    for (scenario, level, seed), pair in sorted(cells.items()):
        if set(pair) != {"P0", "P4"}:
            continue
        base, p4 = pair["P0"], pair["P4"]
        benefit = base.summary["wasted_cpu_s"] - p4.summary["wasted_cpu_s"]
        grouped[scenario][seed].append(benefit)
        pairs.append({"scenario": scenario, "level": level, "seed": seed, "difference": benefit,
                      **{p: {"run_id": r.info["run_id"], **{k: r.summary[k] for k in keys},
                             "outcomes": r.summary["detail"]["outcomes"]} for p, r in pair.items()}})

    def mean_difference(groups: list[list[float]]) -> float:
        return fmean(v for group in groups for v in group)

    effects = [{"scenario": scenario, "n_seeds": len(groups),
                "difference": mean_difference(list(groups.values())),
                "ci95": bootstrap(list(groups.values()), mean_difference)}
               for scenario, groups in sorted(grouped.items())]
    return {"met": sum(e["ci95"] is not None and e["difference"] > 0 for e in effects) >= 2,
            "effects": effects, "pairs": pairs}


def predictability(groups: dict[tuple[str, str, str], list[list[dict[str, Any]]]]) -> dict[str, Any]:
    rows = [r for runs in groups.values() for run in runs for r in run]
    y = np.array([row["label"] for row in rows])
    if not len(y) or np.unique(y).size < 2:
        return {"met": False, "n": len(y), "positive": int(y.sum()), "average_precision": {}}
    names = ("prior", "p4", "retrospective")
    scores = {name: np.array([r[name] for r in rows]) for name in names}
    rng = np.random.default_rng(4)
    distribution = defaultdict(list)
    if all(len(runs) >= 2 for runs in groups.values()):
        positions = defaultdict(list)
        for i, r in enumerate(rows):
            positions[r["run_id"]].append(i)
        strata = [[np.array(positions[run[0]["run_id"]], dtype=int) if run
                   else np.array([], dtype=int) for run in runs] for runs in groups.values()]
        for _ in range(BOOTSTRAPS):
            chosen = np.concatenate([runs[i] for runs in strata
                                     for i in rng.integers(0, len(runs), len(runs))])
            labels = y[chosen]
            if np.unique(labels).size < 2:
                continue
            for name in names:
                value = float(average_precision_score(labels, scores[name][chosen]))
                distribution[name].append(value)
                if name == "prior":
                    distribution["margin"].append(value - 2 * labels.mean())
    margin = interval(distribution["margin"])
    return {"met": margin is not None and margin[0] > 0, "n": len(y), "positive": int(y.sum()),
            "positive_share": float(y.mean()), "bootstrap_draws": len(distribution["margin"]),
            "n_runs": sum(map(len, groups.values())), "margin_ci95": margin,
            "average_precision": {name: {"estimate": float(average_precision_score(y, score)),
                                         "ci95": interval(distribution[name])}
                                  for name, score in scores.items()}}


def plots(output: Path, report: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    from matplotlib import pyplot as plt

    cells = report["significance"]["cells"]
    if cells:
        fig, ax = plt.subplots(figsize=(9, 4))
        ax.bar([f"{r['scenario']} {r['concurrency']}" for r in cells],
               [100 * r["wasted_share"] for r in cells])
        ax.axhline(10, ls="--", color="black", linewidth=1)
        ax.set_ylabel("Непроизводительные CPU-секунды, %")
        ax.tick_params(axis="x", labelrotation=35)
        fig.savefig(output / "wasted-share.png", bbox_inches="tight", dpi=180)
        plt.close(fig)
    labels = [r["label"] for r in rows]
    if len(set(labels)) == 2:
        fig, ax = plt.subplots(figsize=(6, 4))
        for name, label in (("prior", "Оценка до запуска"), ("p4", "Эвристика P4"),
                            ("retrospective", "Ретроспективная оценка")):
            precision, recall, _ = precision_recall_curve(labels, [r[name] for r in rows])
            ax.step(recall, precision, where="post", label=label)
        ax.axhline(fmean(labels), ls="--", color="black", linewidth=1, label="Доля конфликтов данных")
        ax.set(xlabel="Полнота", ylabel="Точность", xlim=(0, 1), ylim=(0, 1.02))
        ax.legend(loc="best")
        fig.savefig(output / "precision-recall.png", bbox_inches="tight", dpi=180)
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--reference-config", type=Path, required=True)
    parser.add_argument("--matrix", type=Path, default=Path("config/conflict_matrix.yaml"))
    parser.add_argument("--replacements", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    runs, excluded = load_runs(args.evidence, args.replacements)
    reference, matrix = read_analytic(args.reference_config), ConflictMatrix(args.matrix)
    groups = defaultdict(list)
    outcomes: Counter[str] = Counter()
    for r in runs:
        if r.collection:
            observed = ops(r)
            outcomes.update(o["outcome"] for o in observed)
            group = (r.scenario, r.info["policy"], r.info["concurrency"])
            groups[group].append(score_run(r, observed, reference, matrix))
    count, positives = outcomes.total(), outcomes["data_conflict"]
    report = {"runs": [r.info["run_id"] for r in runs], "excluded_runs": excluded,
              "n_collection_runs": sum(r.collection for r in runs),
              "n_comparison_runs": sum(not r.collection for r in runs),
              "complete": sum(r.collection for r in runs) == 40 and sum(not r.collection for r in runs) == 24,
              "significance": significance(runs), "predictability": predictability(groups),
              "comparison": comparability(runs),
              "volume": {"met": count >= 1500 and positives >= 150, "n": count,
                         "positive": positives, "outcomes": dict(outcomes)}}
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "metrics.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    rows = [row for group in groups.values() for run in group for row in run]
    with gzip.open(args.out / "scores.json.gz", "wt") as target:
        json.dump(rows, target, ensure_ascii=False)
    plots(args.out, report, rows)


if __name__ == "__main__":
    main()
