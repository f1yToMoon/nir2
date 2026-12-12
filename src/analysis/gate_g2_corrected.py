"""Evaluate the pre-registered fixed-horizon repeat of G2."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import fmean
from typing import Any

import yaml
from sklearn.metrics import average_precision_score

from analysis.gate_g2 import (
    Run,
    ScoredRuns,
    comparison_phases,
    epoch,
    ops,
    paired_effects,
    plots,
    predictability,
    read_analytic,
    read_json,
    score_run,
    significance,
)
from capl.conflicts import ConflictMatrix
from capl.policies import MAINTENANCE
from runner.batch import expand

SERIES = ("stage4_G2_S2", "stage4_G2_S4", "stage4_G2_prediction")


def kafka_signature(result: dict[str, Any]) -> tuple[tuple[str, int, str], ...]:
    horizon = result["warmup_s"] + result["duration_s"]
    if result["background_horizon_s"] != horizon:
        raise ValueError(f"{result['run_id']}: background horizon differs from the load horizon")
    signatures = []
    for feed in result["streams"]["kafka"]:
        last_offered = feed["last_offered_s"]
        if (not feed["ok"] or feed["planned"] != feed["produced"]
                or last_offered is None or not 0 <= last_offered < horizon or feed["errors"]):
            raise ValueError(f"{result['run_id']}: invalid Kafka input for {feed['stream']}")
        signatures.append((feed["stream"], feed["produced"], feed["offered_sha256"]))
    return tuple(sorted(signatures))


def normalized_intents(run: Run) -> list[dict[str, Any]]:
    return [{k: v for k, v in row.items() if k != "op_id"} for row in read_json(run.path, "intents")]


def compare_inputs(block: dict[str, Run], results: dict[str, dict[str, Any]]) -> None:
    base = block["P0"]
    intents = normalized_intents(base)
    kafka = kafka_signature(results[base.path.name])
    if not kafka:
        raise ValueError(f"{base.path.name}: expected a nonempty Kafka input")
    for run in block.values():
        final = results[run.path.name]
        params = run.info["params"]
        if (normalized_intents(run) != intents or kafka_signature(final) != kafka
                or params["golden"] != base.info["params"]["golden"]
                or params["scenario"] != base.info["params"]["scenario"]
                or params["capl_config_sha256"] != base.info["params"]["capl_config_sha256"]
                or final["streams"]["agents"]):
            raise ValueError(f"{run.path.name}: inputs differ from {base.path.name}")


def run_metrics(run: Run, result: dict[str, Any]) -> dict[str, Any]:
    summary = run.summary
    phases = comparison_phases(run)
    cohort = [r for r in read_json(run.path, "ops") if r["controlled"] and r["in_metrics"]]
    started_at = epoch(run.info["started_at"])
    horizons = {}
    debt_metric = summary["detail"]["debt_metric"]
    for name, offset in (("end_of_load", result["background_horizon_s"]),
                         ("end_of_cooldown", result["background_horizon_s"] + result["cooldown_s"])):
        cutoff = started_at + offset
        terminal = Counter(r["outcome"] for r in cohort
                           if r["finished_at"] and epoch(r["finished_at"]) < cutoff)
        latest = max((r for r in summary["detail"]["debt_samples"] if epoch(r["at"]) < cutoff),
                     key=lambda r: epoch(r["at"]), default=None)
        horizons[name] = {
            "commits_per_load_minute": terminal["committed"] * 60 / result["duration_s"],
            "outcomes": terminal,
            "unfinished": len(cohort) - terminal.total(),
            "maintenance_debt": latest[debt_metric] if latest else None,
            "debt_sample_age_s": cutoff - epoch(latest["at"]) if latest else None,
        }
    keys = ("wasted_cpu_s", "wasted_cpu_base_expired_s", "delay_p95_s", "sla_violations", "n_ops",
            "background_cpu_s", "debt_mean", "debt_max", "stream_freshness_p95_s")
    maintenance = [r for r in cohort if r["op_type"] in MAINTENANCE]
    return {"run_id": run.path.name, **{k: summary[k] for k in keys},
            "controlled_cpu_s": summary["detail"]["controlled_cpu_s"],
            "outcomes": summary["detail"]["outcomes"],
            "background_expire": summary["detail"]["background_expire"],
            "background_events": result["stream_freshness"]["n_expected"],
            "maintenance": {
                "intents": len(maintenance),
                "partitions_requested": sum(len(r["footprint_requested"] or ()) for r in maintenance),
                "partitions_committed": sum(len(r["footprint_executed"] or ()) for r in maintenance
                                            if r["outcome"] == "committed"),
                "narrowed_intents": sum(bool(r["scope_narrowed"]) for r in maintenance),
            },
            "kafka": result["streams"]["kafka"], "horizons": horizons, "start_phases": phases}


def load_evidence(root: Path, series_matrix: Path, replacements: Path | None, sha: str
                  ) -> tuple[list[Run], dict[str, dict[str, Any]], int]:
    series = yaml.safe_load(series_matrix.read_text())
    requested = {r["run_id"]: (key, r) for key in SERIES for r in expand(series, key)}
    retired = json.loads(replacements.read_text()) if replacements else {}
    manifest = json.loads((root / "manifest.json").read_text())
    runs, results = [], {}
    verified_files = 0
    for original, (key, cell) in requested.items():
        rid = retired.get(original, {}).get("replacement", original)
        entry = manifest.get(rid)
        if entry is None:
            raise ValueError(f"missing evidence for pre-registered cell {rid}")
        path = root / rid
        for name, file in entry["files"].items():
            with (path / name).open("rb") as source:
                if hashlib.file_digest(source, "sha256").hexdigest() != file["sha256"]:
                    raise ValueError(f"archive hash mismatch: {path / name}")
            verified_files += 1
        info, = read_json(path, "runs")
        summary, = read_json(path, "run_summary")
        result = read_json(path, "run-result")
        identity = (info["run_id"], info["scenario"], info["policy"], info["concurrency"], info["seed"])
        expected = (rid, cell["scenario"], cell["policy"], cell["level"], cell["seed"])
        if (identity != expected or info["params"]["series"] != key or info["git_sha"] != sha
                or entry["git_sha"] != sha or result["git_sha"] != sha
                or info["params"]["routing"] != cell["routing"]
                or info["params"]["variant"] != cell["variant"]
                or not result["validation"]["ok"] or not info["invariants_ok"]):
            raise ValueError(f"unqualified evidence: {path}")
        freshness = result["stream_freshness"]
        if not freshness["complete"] or entry["stream_events"] != freshness["n_expected"]:
            raise ValueError(f"stream telemetry incomplete: {path}")
        kafka = kafka_signature(result)
        if not kafka or sum(feed[1] for feed in kafka) > freshness["n_expected"]:
            raise ValueError(f"Kafka feed missing from stream logs: {path}")
        if (result["warmup_s"], result["duration_s"], result["cooldown_s"]) != (180, 1500, 120):
            raise ValueError(f"unexpected run horizon: {path}")
        runs.append(Run(path, info, summary))
        results[rid] = result
    return runs, results, verified_files


def evaluate(runs: list[Run], results: dict[str, dict[str, Any]], reference_config: Path
             ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    reference = read_analytic(reference_config)
    matrix = ConflictMatrix(Path("config/conflict_matrix.yaml"))
    blocks = defaultdict(dict)
    forecast: ScoredRuns = defaultdict(dict)
    for run in runs:
        policy = run.info["policy"]
        seed = run.info["seed"]
        if policy == "P0":
            forecast[(run.scenario, policy, run.info["concurrency"])][seed] = score_run(
                run, ops(run), reference, matrix)
        if not run.info["params"]["series"].endswith("_prediction"):
            blocks[(run.scenario, seed)][policy] = run
    pairs = defaultdict(list)
    for (scenario, seed), block in sorted(blocks.items()):
        compare_inputs(block, results)
        metrics = {p: run_metrics(run, results[run.path.name]) for p, run in block.items()}
        comparisons = [("P0", policy) for policy in sorted(block.keys() - {"P0"})]
        comparisons.extend((policy, "P4") for policy in sorted(block.keys() & {"P1", "P2"}))
        for control, candidate in comparisons:
            pairs[f"{control}_minus_{candidate}"].append({
                "scenario": scenario, "seed": seed, control: metrics[control], candidate: metrics[candidate],
                "difference": metrics[control]["wasted_cpu_s"] - metrics[candidate]["wasted_cpu_s"],
            })
    effects = {policy: paired_effects(values, lambda p: p["difference"]) for policy, values in pairs.items()}
    prediction = predictability(forecast)
    rows = [r for by_seed in forecast.values() for cell in by_seed.values() for r in cell]
    by_scenario = {}
    for (scenario, _, _), by_seed in forecast.items():
        selected = [r for cell in by_seed.values() for r in cell]
        labels = [r["label"] for r in selected]
        fields = ("prior", "p4", "predicted_duration_s")
        by_scenario[scenario] = {"n": len(labels), "positive": sum(labels),
                                 "positive_share": fmean(labels) if labels else None,
                                 "ap": {f: float(average_precision_score(labels, [r[f] for r in selected]))
                                        for f in fields} if len(set(labels)) == 2 else {}}
    return {
        "significance": significance(runs),
        "predictability": prediction,
        "forecast_by_scenario": by_scenario,
        "comparison": {"met": sum(e["difference"] > 0 and e["ci95"] is not None
                                  for e in effects["P0_minus_P4"]) >= 2, "effects": effects, "pairs": pairs},
    }, rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--reference-config", type=Path, required=True)
    parser.add_argument("--measurement-sha", required=True)
    parser.add_argument("--series-matrix", type=Path, default=Path("config/experiments/matrix.yaml"))
    parser.add_argument("--replacements", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    runs, results, n_files = load_evidence(args.evidence, args.series_matrix, args.replacements,
                                          args.measurement_sha)
    report, rows = evaluate(runs, results, args.reference_config)
    report.update({"verified_files": n_files, "n_runs": len(runs), "measurement_sha": args.measurement_sha})
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "metrics.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    with gzip.open(args.out / "scores.json.gz", "wt") as target:
        json.dump(rows, target, ensure_ascii=False)
    plots(args.out, report, rows)


if __name__ == "__main__":
    main()
