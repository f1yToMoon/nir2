#!/usr/bin/env bash
# Sequential execution on the stand. A failed run stops the series and retains its log.
set -euo pipefail
cd "$(dirname "$0")/.."
series="${1:-all}"
if (( $# )); then shift; fi
source_paths=(src tests scripts config infra api schemas Makefile pyproject.toml)
if [ -n "$(git status --porcelain --untracked-files=all -- "${source_paths[@]}")" ]; then
  echo "Commit implementation and configuration before running a comparison." >&2
  exit 1
fi
run_sha=$(git rev-parse HEAD)
results=results/stage-4
exec 9>"$results/series.lock"
flock -n 9
case "$series" in
  correct|stage4_G2_*) results="$results/corrected" ;;
esac
mkdir -p "$results/logs" "$results/evidence"
compose=(docker compose --env-file infra/.env -f infra/docker-compose.yml)
replacement_args=()
if [ -f "$results/replacements.json" ]; then
  replacement_args=(--replacements "$results/replacements.json")
fi
run_series() {
  echo "$(date -u +%FT%TZ) $1 $run_sha"
  if [ "$(git rev-parse HEAD)" != "$run_sha" ]; then
    echo "HEAD changed between series" >&2
    return 1
  fi
  local key="$1"
  shift
  "${compose[@]}" exec -T -e "GIT_SHA=$run_sha" runner python3 -m runner.batch \
    --matrix config/experiments/matrix.yaml --series "$key" --stop-on-error \
    --run-logs "$results/logs" --evidence "$results/evidence" "${replacement_args[@]}" "$@"
}
case "$series" in
  all)
    run_series stage4_p2_check
    run_series stage4_E3_preliminary
    run_series stage4_E2_first_half
    ;;
  stage4_p2_check|stage4_E3_preliminary|stage4_E2_first_half)
    run_series "$series" "$@"
    ;;
  correct)
    if (( $# )); then
      echo "Run the complete G2 series with 'correct', or select one series explicitly." >&2
      exit 2
    fi
    run_series stage4_G2_S2
    run_series stage4_G2_S4
    run_series stage4_G2_prediction
    reference=$(mktemp)
    trap 'rm -- "$reference"' EXIT
    git show stage-3:config/capl.yaml > "$reference"
    PYTHONPATH=src MPLBACKEND=Agg .venv/bin/python -m analysis.gate_g2_corrected \
      --evidence "$results/evidence" --reference-config "$reference" --measurement-sha "$run_sha" \
      --out "$results/analysis" "${replacement_args[@]}"
    ;;
  stage4_G2_S2|stage4_G2_S4|stage4_G2_prediction)
    run_series "$series" "$@"
    ;;
  *)
    echo "Unknown series: $series" >&2
    exit 2
    ;;
esac
