from __future__ import annotations

from datetime import date
from pathlib import Path
from unittest.mock import patch

import pytest
import requests
import schemathesis
import yaml
from fastapi.testclient import TestClient

from capl.config import CaplConfig, PolicySettings
from capl.debt import maintenance_debt
from capl.main import build_service
from capl.policies import Context, decide
from capl.telemetry import NullTelemetry
from runner.advisor import AdvisorClient
from runner.env import Env

TODAY = date(2026, 11, 30)
HOT = "dt=2026-11-29/key_bucket=0"
COLD = "dt=2026-11-28/key_bucket=0"
API = Path(__file__).resolve().parents[2] / "api/advisor.openapi.yaml"


def test_openapi_lifecycle_and_slot_conflict():
    schema = schemathesis.openapi.from_dict(yaml.safe_load(API.read_text()))
    telemetry = NullTelemetry()
    telemetry.keep = True
    service = build_service(CaplConfig(), telemetry=telemetry, enricher=False)
    with TestClient(service.advisor_app) as client:
        def call(path, method, status, body=None, **params):
            case = schema[path][method].Case(path_parameters=params or None)
            response = client.request(method, case.formatted_path, json=body)
            assert response.status_code == status, response.text
            case.validate_response(response)
            return response.json() if response.content else None

        call("/healthz", "GET", 200)
        call("/v1/state", "GET", 200)
        call("/v1/policy", "PUT", 200, {"policy": "P2"})
        run = {"run_id": "test", "scenario": "S2", "policy": "P2", "seed": 11,
               "started_at": 0, "logical_today": TODAY.isoformat()}
        call("/v1/runs", "POST", 201, run)
        call("/v1/runs", "POST", 409, {**run, "run_id": "other"})
        call("/v1/policy", "PUT", 409, {"policy": "P3"})
        intent = {"run_id": "test", "op_id": "one", "table": "bench.events", "op_type": "rewrite_data",
                  "narrowable": True, "footprint": {"partitions": [HOT, COLD]}}
        decision = call("/v1/intents", "POST", 201, intent)
        assert decision["action"] == "narrow"
        assert decision["footprint"]["partitions"] == [COLD]
        assert call("/v1/intents", "POST", 201, intent) == decision
        call("/v1/intents", "POST", 400, {**intent, "run_id": "wrong"})
        call("/v1/intents", "POST", 201, {**intent, "op_id": "two"})
        call("/v1/intents/{intent_id}/reevaluate", "POST", 404, intent_id="absent")
        assert call("/v1/intents/{intent_id}/reevaluate", "POST", 200, intent_id="one") == decision
        start = {"slot": "s0", "started_at": 4, "footprint": {"partitions": [COLD]}}
        call("/v1/intents/{intent_id}/start", "POST", 200, start, intent_id="one")
        call("/v1/intents/{intent_id}/start", "POST", 409, start, intent_id="two")
        call("/v1/intents/{intent_id}/heartbeat", "POST", 204, {"at": 5, "progress": .5},
             intent_id="one")
        finish = {"outcome": "committed", "finished_at": 6}
        call("/v1/intents/{intent_id}/finish", "POST", 200, finish, intent_id="one")
        call("/v1/intents/{intent_id}/start", "POST", 200, start, intent_id="two")
        call("/v1/intents/{intent_id}/finish", "POST", 200, finish, intent_id="two")
        call("/v1/risk/{namespace}/{table}", "GET", 200, namespace="bench", table="events")
        call("/v1/runs/{run_id}/finish", "POST", 200, run_id="test")
        assert len(telemetry.rows["decisions"]) == 2
        assert not service.proxy.state.slot_ops


def context(**changes):
    fields = dict(op_id="op", op_type="rewrite_data", partitions=(HOT, COLD), narrowable=True,
                  logical_today=TODAY, now=500., run_started_at=0., sla_deadline=2400.,
                  deferrals=0, debt=0.5, conflicts={1: frozenset({HOT})}, seed=11)
    return Context(**{**fields, **changes})


def test_baselines_and_constraints():
    cfg = PolicySettings()
    assert decide("P0", context(), cfg).action.name == "run_now"
    assert decide("P1", context(), cfg).action.name == "run_now"
    assert decide("P2", context(), cfg).action.partitions == (COLD,)
    assert decide("P2", context(partitions=(HOT,)), cfg).action.name == "skip"
    assert decide("P3", context(), cfg).action.delay_s == 1300
    assert decide("P3", context(debt=0.61), cfg).action.name == "run_now"
    assert decide("P3", context(debt=None), cfg).action.name == "run_now"
    assert decide("P3", context(sla_deadline=1000), cfg).action.name == "run_now"
    assert decide("P4", context(debt=1), cfg).action.partitions == (COLD,)
    all_hot = {1: frozenset({HOT, COLD})}
    assert decide("P4", context(conflicts=all_hot), cfg).action.delay_s == 120
    assert decide("P4", context(conflicts=all_hot, deferrals=6), cfg).action.name == "run_now"
    dml = context(op_type="cow_dml", narrowable=False, debt=1)
    assert decide("P4", dml, cfg).action.delay_s == 120


def test_explore_propensity_and_stable_seed():
    cfg = PolicySettings()
    choices = [decide("explore", context(seed=s), cfg) for s in range(100)]
    assert {c.action.name for c in choices} == {"run_now", "delay", "narrow"}
    for s, choice in enumerate(choices):
        assert choice == decide("explore", context(seed=s), cfg)
        expected = 0.5 / len(choice.candidates) + (0.5 if choice.action.name == "run_now" else 0)
        assert choice.propensity == pytest.approx(expected)
    assert all(a.name != "delay" for a in decide("explore", context(debt=0.7), cfg).candidates)


def test_debt_reduces_after_compaction_and_accounts_for_large_partitions():
    target = 2**27
    fragmented = dict(data_files=40, data_bytes=15 * 2**20, sub_mib_files=40, small_files=40)
    compacted = dict(data_files=1, data_bytes=15 * 2**20, sub_mib_files=0, small_files=1)
    large = dict(data_files=3, data_bytes=250 * 2**20, sub_mib_files=0, small_files=0)
    before = maintenance_debt([fragmented], target)
    after = maintenance_debt([compacted], target)
    assert before["excess_data_file_share"] == 39 / 40
    assert after["excess_data_file_share"] == 0
    assert before["small_file_ratio"] == after["small_file_ratio"] == 1
    assert maintenance_debt([large], target)["excess_data_file_share"] == 1 / 3
    assert maintenance_debt([], target)["excess_data_file_share"] is None


def test_reevaluation_uses_latest_health_and_counts_deferrals():
    telemetry = NullTelemetry()
    telemetry.keep = True
    service = build_service(CaplConfig(), telemetry=telemetry, enricher=False)
    with TestClient(service.advisor_app) as client:
        with patch("capl.advisor.launch.time.time", return_value=500):
            assert client.post("/v1/runs", json={"run_id": "x", "scenario": "S2", "policy": "P3",
                                                 "seed": 5, "started_at": 1}).status_code == 201
            response = client.post("/v1/intents", json={
                "run_id": "x", "op_id": "i", "table": "bench.events", "op_type": "rewrite_data",
                "footprint": {"partitions": [COLD]}, "sla_deadline": 5400,
                "health": {"available_at": 495, "debt": .5},
            })
            assert response.json()["action"] == "delay"
            retry = response.json()["retry_at"]
            assert client.post("/v1/intents/i/reevaluate").json()["action"] == "delay"
        with patch("capl.advisor.launch.time.time", return_value=retry + 301):
            response = client.post("/v1/intents/i/reevaluate", json={"available_at": retry, "debt": .9})
            assert response.json()["action"] == "run_now"
            assert telemetry.rows["decisions"][-1]["features"]["n_deferrals"] == 1


def test_runner_fails_open_on_advisor_timeout(monkeypatch):
    advisor = AdvisorClient(Env())
    advisor.run_id = "r"

    def timeout(*_args, **_kwargs):
        raise requests.Timeout("test timeout")

    monkeypatch.setattr(advisor, "_post", timeout)
    plan = advisor.decide({"op_id": "r-o", "footprint": {"partitions": [HOT, COLD]}},
                          {HOT: 123, COLD: 234}, lambda: None)
    assert plan.action == "run_now"
    assert plan.selected == plan.requested == [HOT, COLD]
    assert not plan.registered and plan.decision_id is None
    assert advisor.errors[0]["phase"] == "decision"
