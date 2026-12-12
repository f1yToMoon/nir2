from pathlib import Path
from unittest.mock import patch

import pytest

from analysis.gate_g2 import Run
from analysis.gate_g2_corrected import compare_inputs


def test_equal_kafka_counts_do_not_qualify_when_payload_or_horizon_differs():
    params = {"golden": {}, "scenario": {}, "capl_config_sha256": "same"}
    p0, p4 = (Run(Path(policy), {"params": params}, {}) for policy in ("P0", "P4"))

    def result(run_id, sha="equal", last=19):
        return {
            "run_id": run_id, "warmup_s": 5, "duration_s": 15, "background_horizon_s": 20,
            "streams": {"kafka": [{"stream": "ingest", "planned": 10, "produced": 10, "ok": True,
                                   "offered_sha256": sha, "last_offered_s": last, "errors": []}],
                        "agents": []},
        }

    with patch("analysis.gate_g2_corrected.normalized_intents", return_value=[]):
        compare_inputs({"P0": p0, "P4": p4}, {"P0": result("P0"), "P4": result("P4")})
        with pytest.raises(ValueError, match="inputs differ"):
            compare_inputs({"P0": p0, "P4": p4}, {"P0": result("P0"), "P4": result("P4", sha="diff")})
        with pytest.raises(ValueError, match="invalid Kafka input"):
            compare_inputs({"P0": p0, "P4": p4}, {"P0": result("P0"), "P4": result("P4", last=20)})
