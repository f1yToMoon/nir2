"""Resumable series of runs from config/experiments/matrix.yaml (tz/06 step 3.8, tz/05 §5).

    python3 -m runner.batch --matrix config/experiments/matrix.yaml --series E3_main [--dry-run]

Each run is a separate process (`runner.main run`): one Spark application and one run id per run
(the run id is a static header of the slot catalogs). Finished runs are skipped only after
validation of the saved result; an invalid finished result stops resumption without overwriting it.
"""
from __future__ import annotations

import argparse
import itertools
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

from runner.resume import require_valid_result, results_dir


def expand(matrix: dict[str, Any], series: str) -> list[dict[str, Any]]:
    d = matrix.get("defaults", {})
    s = matrix["series"][series]
    seeds = s.get("seeds", d.get("seeds", [11]))
    out: list[dict[str, Any]] = []
    for scen, r, seed in itertools.product(s["scenarios"], s["runs"], seeds):
        levels = r.get("concurrency", s.get("concurrency", ["mid"]))
        for lv in levels:
            short = scen.split("_")[0]
            variant = r.get("variant", s.get("variant"))
            tag = f"-{r['tag']}" if r.get("tag") else ""
            v = f"-{variant}" if variant else ""
            routing = r.get("routing", d.get("routing", "proxy"))
            out.append({"run_id": f"{series}-{short}-{r['policy']}-{lv}-s{seed}{v}{tag}"
                                  + ("-bypass" if routing == "bypass" else ""),
                        "scenario": scen, "policy": r["policy"], "level": lv, "seed": seed,
                        "variant": variant, "routing": routing, "overrides": s.get("overrides")})
    if s.get("paired_order"):
        order = {r["policy"]: i for i, r in enumerate(s["runs"])}

        def arm_order(run: dict[str, Any]) -> int:
            position = order[run["policy"]]
            block = seeds.index(run["seed"])
            if len(order) > 2:
                return (position - block) % len(order)
            return position if block % 2 == 0 else -position

        out.sort(key=lambda r: (
            s["scenarios"].index(r["scenario"]), s["concurrency"].index(r["level"]),
            seeds.index(r["seed"]), arm_order(r),
        ))
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--matrix", required=True)
    ap.add_argument("--series", required=True)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--run-logs", type=Path)
    ap.add_argument("--evidence", type=Path)
    ap.add_argument("--stop-on-error", action="store_true")
    ap.add_argument("--only", help="run one pre-registered cell by its run ID")
    ap.add_argument("--run-suffix", default="", help="use a new run ID when retaining a failed attempt")
    ap.add_argument("--replacements", type=Path, help="replace archived run IDs without changing parameters")
    args = ap.parse_args(argv)
    runs = expand(yaml.safe_load(Path(args.matrix).read_text()), args.series)
    if args.only is not None:
        runs = [r for r in runs if r["run_id"] == args.only]
        if not runs:
            ap.error("--only must match a run ID in the selected series")
    if args.replacements is not None:
        replacements = json.loads(args.replacements.read_text())
        for r in runs:
            original = r["run_id"]
            if original in replacements:
                new_id = replacements[original]["replacement"]
                suffix = new_id.removeprefix(original)
                if not suffix.startswith("-retry") or not suffix[6:].isdigit():
                    ap.error(f"replacement must append -retryN to {original}")
                r["run_id"] = new_id
    if args.run_suffix:
        if not all(c.isascii() and (c.isalnum() or c in "-_") for c in args.run_suffix):
            ap.error("--run-suffix must contain only letters, digits, - or _")
        for r in runs:
            r["run_id"] += args.run_suffix
    if args.dry_run:
        for run in runs:
            print(run)
        return 0
    from runner.db import DB
    from runner.env import Env
    env = Env()
    db = DB(env.pg_dsn, env.pg_schema)
    try:
        done = {r["run_id"] for r in db.query("SELECT run_id FROM {s}.runs WHERE status = 'finished'")}
    finally:
        db.close()
    rc = 0
    for r in runs:
        if r["run_id"] in done:
            require_valid_result(results_dir(args.series) / f"{r['run_id']}.json")
            print("skip finished", r["run_id"], flush=True)
            continue
        cmd = [sys.executable, "-m", "runner.main", "run", "--scenario", r["scenario"], "--policy",
               r["policy"], "--concurrency", r["level"], "--seed", str(r["seed"]), "--run-id",
               r["run_id"], "--series", args.series]
        if r["variant"]:
            cmd += ["--variant", r["variant"]]
        if r["overrides"]:
            cmd += ["--overrides", json.dumps(r["overrides"])]
        print(" ".join(cmd), flush=True)
        env_vars = {**os.environ, "CATALOG_ROUTING": r["routing"]}
        if args.run_logs is None:
            code = subprocess.call(cmd, env=env_vars)
        else:
            args.run_logs.mkdir(parents=True, exist_ok=True)
            with (args.run_logs / f"{r['run_id']}.log").open("xb") as log:
                code = subprocess.call(cmd, env=env_vars, stdout=log, stderr=subprocess.STDOUT)
        rc |= code
        if args.evidence is not None and (results_dir(args.series) / f"{r['run_id']}.json").is_file():
            root = Path(__file__).resolve().parents[2]
            export = [sys.executable, str(root / "scripts/stage3_artifacts.py"),
                      "--runs", r["run_id"], "--out", str(args.evidence),
                      "--results-dir", str(results_dir(args.series))]
            if args.run_logs is not None:
                export.extend(["--log-dir", str(args.run_logs)])
            rc |= subprocess.call(export)
        if rc and args.stop_on_error:
            return rc
    return rc


if __name__ == "__main__":
    sys.exit(main())
