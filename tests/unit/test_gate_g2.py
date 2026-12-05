from pathlib import Path

import pytest

from analysis import gate_g2


def test_g2_window_uses_launch_and_keeps_drained_work_separate():
    run = gate_g2.Run(Path(), {
        "started_at": "2026-12-05T00:00:00+00:00",
        "params": {"scenario": {"warmup_s": 180, "duration_s": 1500, "cooldown_s": 120}},
    }, {})
    assert gate_g2.start_phase(run, "2026-12-05T00:27:59.999+00:00") == "load"
    assert gate_g2.start_phase(run, "2026-12-05T00:28:00+00:00") == "cooldown"
    assert gate_g2.start_phase(run, "2026-12-05T00:30:00+00:00") == "drain"
    assert gate_g2.start_phase(run, None) == "not_started"


def test_g2_bootstrap_keeps_each_seed_together_across_policies(monkeypatch):
    monkeypatch.setattr(gate_g2, "BOOTSTRAPS", 100)

    def rows(good):
        return [
            {"label": 1, "prior": int(good), "p4": 1, "retrospective": 1, "start_phase": "load"},
            {"label": 0, "prior": int(not good), "p4": 0, "retrospective": 0, "start_phase": "load"},
            {"label": 0, "prior": int(not good), "p4": 0, "retrospective": 0, "start_phase": "load"},
        ]

    result = gate_g2.predictability({
        ("S2", "P0", "mid"): {101: rows(False), 102: rows(True)},
        ("S2", "explore", "mid"): {101: rows(False), 102: rows(True)},
        ("S4", "P0", "high"): {101: rows(False), 102: rows(True)},
        ("S4", "explore", "high"): {101: rows(False), 102: rows(True)},
    })
    assert result["n_seed_blocks"] == 2
    assert [r["n"] for r in result["by_seed"]] == [12, 12]
    assert result["margin_ci95"] == pytest.approx([-1 / 3, 1 / 3])
    assert result["margin_ci95"] != result["registered_stratified_bootstrap"]["margin_ci95"]
    assert not result["met"]
