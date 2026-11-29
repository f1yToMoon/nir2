from __future__ import annotations

from typing import Any

from analysis import calibrate_fallback as calibration
from capl.config import AnalyticConfig, DurationCoefficients


class Sample:
    collection = True

    def __init__(self, seed: int, rows: list[dict[str, Any]]) -> None:
        self.info = {"seed": seed}
        self.rows = rows


def test_fallback_coefficients_ignore_holdout_values(monkeypatch):
    baseline = AnalyticConfig(
        duration_fallback={"rewrite_data": DurationCoefficients(a_s=20, b_s_per_gb=90)},
        cost_fallback_cpu_s_per_gb={"rewrite_data": 300},
    )
    monkeypatch.setattr(calibration, "ops", lambda run: run.rows)

    def op(gib: int, finish: int) -> dict[str, Any]:
        return {"op_type": "rewrite_data", "outcome": "committed", "bytes_est": gib * 2**30,
                "started_at": "2026-11-29T00:00:00+00:00",
                "finished_at": f"2026-11-29T00:00:{finish:02d}+00:00",
                "cost_detail": {"complete": True}, "cpu_ms": gib * 1000}

    train = [op(size, 2 + 3 * size) for size in range(1, 11)]
    run = [Sample(101, train), Sample(102, [op(2, 50)])]
    fitted = calibration.calibrate(run, baseline)
    actual = fitted["duration_fallback"]["rewrite_data"]
    assert abs(actual["a_s"] - 2) < 1e-9
    assert abs(actual["b_s_per_gb"] - 3) < 1e-9
    assert fitted["classes"]["rewrite_data"]["updated"]["duration_mae_s"] > 40
