"""Run and intent lifecycle for the launch API."""
from __future__ import annotations

import asyncio
import time
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, Field, FiniteFloat, ValidationError
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError

from capl.config import CaplConfig, PolicySettings
from capl.conflicts import ConflictContext, ConflictMatrix
from capl.enricher import partition_to_str
from capl.features import CommitObservation, recent_conflicts
from capl.policies import ActionName, Context, PolicyName, decide
from capl.state import StateStore
from capl.telemetry import TelemetrySink, ts

OpType = Literal[
    "append", "stream_upsert", "overwrite", "cow_dml", "mor_delete", "mor_update",
    "mor_merge", "rewrite_data", "rewrite_deletes", "expire", "orphan_cleanup",
]
Outcome = Literal[
    "committed", "data_conflict", "retry_exhausted", "base_expired", "history_unresolved",
    "commit_unknown", "noop", "error", "skipped",
]
Nonnegative = Annotated[int, Field(ge=0)]


class PolicyConfig(BaseModel):
    policy: PolicyName
    policy_params: dict[str, object] = Field(default_factory=dict)


class RunStart(PolicyConfig):
    run_id: str
    scenario: str
    seed: int
    model_version: str | None = None
    logical_today: date | None = None
    started_at: FiniteFloat | None = None


class RunInfo(BaseModel):
    run_id: str
    policy: PolicyName
    status: Literal["running", "finished"]


class Footprint(BaseModel):
    partitions: list[str] = Field(default_factory=list)
    predicate: str | None = None
    files_est: Nonnegative | None = None


class HealthObservation(BaseModel):
    available_at: FiniteFloat
    debt: float | None = Field(default=None, ge=0, le=1)


class IntentRequest(BaseModel):
    run_id: str
    op_id: str
    table: str
    op_type: OpType
    mode: Literal["copy-on-write", "merge-on-read"] | None = None
    isolation: Literal["serializable", "snapshot"] | None = None
    footprint: Footprint
    bytes_est: Nonnegative = 0
    rows_est: Nonnegative = 0
    narrowable: bool = False
    priority: int = 0
    sla_deadline: FiniteFloat | None = None
    submitted_at: FiniteFloat | None = None
    health: HealthObservation | None = None
    partition_bytes: dict[str, Nonnegative] = Field(default_factory=dict)
    format_version: Literal[2, 3] = 2
    operation_seed: int = 0


class Candidate(BaseModel):
    action: ActionName
    delay_s: float = 0
    partitions_kept: int
    partitions: list[str]
    feasible: bool = True


class Decision(BaseModel):
    intent_id: str
    decision_id: str
    action: ActionName
    retry_at: float | None = None
    footprint: Footprint
    dur_pred_s: float
    cost_pred_cpu_s: float
    policy: PolicyName
    propensity: float | None = None
    candidates: list[Candidate]
    reason: str


class StartRequest(BaseModel):
    slot: str
    started_at: FiniteFloat
    footprint: Footprint | None = None
    spark_job_group: str | None = None


class Heartbeat(BaseModel):
    at: FiniteFloat
    progress: float = Field(ge=0, le=1)
    tasks_done: Nonnegative | None = None
    tasks_total: Nonnegative | None = None


class FinishRequest(BaseModel):
    outcome: Outcome
    finished_at: FiniteFloat
    commit_requested_at: FiniteFloat | None = None
    attempts: Nonnegative | None = None
    cpu_ms: Nonnegative | None = None
    run_ms: Nonnegative | None = None
    bytes_written: Nonnegative | None = None
    snapshot_id: int | None = None
    error_class: str | None = None
    error_message: str | None = None


@dataclass
class _Intent:
    request: IntentRequest
    decision: Decision
    submitted: IntentRequest
    started: StartRequest | None = None
    progress: Heartbeat | None = None
    finished: FinishRequest | None = None
    deferrals: int = 0


class LaunchAdvisor:
    def __init__(
        self, cfg: CaplConfig, state: StateStore, telemetry: TelemetrySink,
        flush: Callable[[], Awaitable[object]], check_available: Callable[[], Awaitable[None]],
        s3_properties: dict[str, str],
    ) -> None:
        self.cfg = cfg
        self.state = state
        self.telemetry = telemetry
        self.flush = flush
        self.check_available = check_available
        self.s3_properties = s3_properties
        self.default_settings = cfg.policy
        self.run_settings = cfg.policy
        matrix_path = Path(__file__).resolve().parents[3] / "config" / "conflict_matrix.yaml"
        self.matrix = ConflictMatrix(matrix_path if matrix_path.is_file()
                                     else Path("/config/conflict_matrix.yaml"))
        self.run: RunStart | None = None
        self.finished: RunInfo | None = None
        self.intents: dict[str, _Intent] = {}
        self.finishing = False
        self.router = APIRouter()
        self.router.add_api_route("/v1/runs", self.start_run, methods=["POST"], status_code=201)
        self.router.add_api_route("/v1/runs/{run_id}/finish", self.finish_run, methods=["POST"])
        self.router.add_api_route("/v1/intents", self.create_intent, methods=["POST"], status_code=201)
        self.router.add_api_route("/v1/intents/{intent_id}/reevaluate", self.reevaluate, methods=["POST"])
        self.router.add_api_route("/v1/intents/{intent_id}/start", self.start_intent, methods=["POST"])
        self.router.add_api_route("/v1/intents/{intent_id}/heartbeat", self.heartbeat, methods=["POST"],
                                  status_code=204)
        self.router.add_api_route("/v1/intents/{intent_id}/finish", self.finish_intent, methods=["POST"])
        self.router.add_api_route("/v1/policy", self.set_policy, methods=["PUT"])
        self.router.add_api_route("/v1/risk/{namespace}/{table}", self.risk, methods=["GET"])

    async def start_run(self, req: RunStart) -> RunInfo:
        await self.check_available()
        if self.run is not None and (self.run != req or self.finishing):
            raise HTTPException(409, "another run is active")
        if self.run is None:
            self.run_settings = self._settings(req)
            self.state.reset()
            self.intents.clear()
            self.run = req
        return RunInfo(run_id=req.run_id, policy=req.policy, status="running")

    async def finish_run(self, run_id: str) -> RunInfo:
        await self.check_available()
        if self.run is None:
            if self.finished is not None and self.finished.run_id == run_id:
                return self.finished
            raise HTTPException(404, "run not found")
        if self.run.run_id != run_id:
            raise HTTPException(404, "run not found")
        if self.finishing:
            raise HTTPException(409, "run is already finishing")
        self.finishing = True
        try:
            await self.flush()
            info = RunInfo(run_id=run_id, policy=self.run.policy, status="finished")
            self.finished = info
            self.run = None
            self.state.reset()
            return info
        finally:
            self.finishing = False

    def _run(self, run_id: str) -> RunStart:
        if self.run is None or self.run.run_id != run_id or self.finishing:
            raise HTTPException(400, "run is not active")
        return self.run

    def _intent(self, intent_id: str) -> _Intent:
        if self.run is None or self.finishing or intent_id not in self.intents:
            raise HTTPException(404, "intent not found")
        return self.intents[intent_id]

    def _settings(self, req: PolicyConfig) -> PolicySettings:
        values = self.default_settings.model_dump(by_alias=True)
        try:
            for key, value in req.policy_params.items():
                if key not in {"P2", "P3", "P4", "explore", "debt", "max_deferrals", "delay_grid_s"}:
                    raise ValueError(f"unsupported policy parameter: {key}")
                base = values[key]
                values[key] = ({**base, **value}
                               if isinstance(base, dict) and isinstance(value, dict) else value)
            return PolicySettings.model_validate({**values, "active": req.policy})
        except (ValidationError, ValueError) as exc:
            raise HTTPException(400, str(exc)) from exc

    def _resolve_predicate(self, name: str, predicate: str) -> list[str]:
        catalog = RestCatalog("advisor", uri=self.cfg.proxy.upstream_uri, **self.s3_properties)
        table = catalog.load_table(name)
        specs = table.specs()
        return sorted({
            partition_to_str(dict(zip(
                (field.name for field in specs[task.file.spec_id].fields),
                task.file.partition, strict=True,
            )))
            for task in table.scan(row_filter=predicate).plan_files()
        })

    def _decide(self, req: IntentRequest, run: RunStart, kind: str, deferrals: int,
                health: HealthObservation | None) -> Decision:
        at = time.time()
        day = run.logical_today or datetime.fromtimestamp(at, UTC).date()
        if health is not None and health.available_at > at:
            raise HTTPException(400, "health observation is from the future")
        table = self.state.tables.get(req.table)
        op_class = "overwrite_opts" if req.op_type == "overwrite" and req.isolation else req.op_type
        window_s = self.run_settings.reactive.recent_window_s
        conflicts = recent_conflicts(
            self.matrix, ConflictContext(op_class, req.isolation or "serializable", req.format_version),
            req.footprint.partitions,
            (CommitObservation(r.snapshot_id, r.t, r.available_at, r.op_class, frozenset(r.partitions))
             for r in table.commits if r.run_id == req.run_id) if table is not None else (),
            at, window_s,
        )
        run_start = run.started_at if run.started_at is not None else at
        ctx = Context(str(req.operation_seed), req.op_type, tuple(req.footprint.partitions),
                      req.narrowable, day, at, run_start, req.sla_deadline, deferrals,
                      health.debt if health is not None else None, conflicts, run.seed)
        try:
            choice = decide(run.policy, ctx, self.run_settings)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        action = choice.action
        selected_bytes = (sum(req.partition_bytes.get(p, 0) for p in action.partitions)
                          if req.partition_bytes else req.bytes_est)
        duration, cost = self.cfg.analytic.estimate(req.op_type, selected_bytes)
        parts = list(action.partitions)
        decision = Decision(
            intent_id=req.op_id, decision_id=uuid4().hex, action=action.name,
            retry_at=at + action.delay_s if action.name == "delay" else None,
            footprint=Footprint(partitions=parts, files_est=req.footprint.files_est),
            dur_pred_s=duration, cost_pred_cpu_s=cost, policy=run.policy, propensity=choice.propensity,
            candidates=[Candidate(action=c.name, delay_s=c.delay_s, partitions_kept=len(c.partitions),
                                  partitions=list(c.partitions)) for c in choice.candidates],
            reason=choice.reason,
        )
        self.telemetry.write("decisions", {
            "decision_id": decision.decision_id, "run_id": run.run_id, "op_id": req.op_id,
            "at": ts(at * 1000), "kind": kind, "policy": run.policy, "action": action.name,
            "delay_s": action.delay_s, "propensity": decision.propensity,
            "features": {"footprint_requested": req.footprint.partitions, "bytes_est": selected_bytes,
                         "dur_pred_s": duration, "cost_pred_cpu_s": cost, "n_deferrals": deferrals,
                         "conflict_snapshot_ids": sorted(conflicts), "recent_window_s": window_s,
                         "health": health.model_dump() if health is not None else None},
            "candidates": [candidate.model_dump() for candidate in decision.candidates],
            "reason": decision.reason,
        })
        return decision

    async def create_intent(self, req: IntentRequest) -> Decision:
        await self.check_available()
        run = self._run(req.run_id)
        old = self.intents.get(req.op_id)
        if old is not None:
            if old.submitted != req:
                raise HTTPException(400, "op_id is already used by a different intent")
            return old.decision
        submitted = req
        if req.footprint.predicate is not None:
            if req.footprint.partitions:
                raise HTTPException(400, "specify either a predicate or explicit partitions")
            try:
                parts = await asyncio.to_thread(self._resolve_predicate, req.table, req.footprint.predicate)
            except (ValueError, NoSuchTableError) as exc:
                raise HTTPException(400, str(exc)) from exc
            if self._run(req.run_id) is not run:
                raise HTTPException(400, "run ended during footprint resolution")
            old = self.intents.get(req.op_id)
            if old is not None:
                if old.submitted != submitted:
                    raise HTTPException(400, "op_id is already used by a different intent")
                return old.decision
            req = req.model_copy(update={"footprint": Footprint(
                partitions=parts, files_est=req.footprint.files_est)})
        decision = self._decide(req, run, "intent", 0, req.health)
        self.intents[req.op_id] = _Intent(req, decision, submitted)
        return decision

    async def reevaluate(self, intent_id: str, health: HealthObservation | None = None) -> Decision:
        await self.check_available()
        intent = self._intent(intent_id)
        if (intent.started is None and intent.finished is None
                and intent.decision.action == "delay"
                and time.time() >= (intent.decision.retry_at or 0)):
            count = intent.deferrals + 1
            intent.decision = self._decide(intent.request, self._run(intent.request.run_id),
                                           "reevaluate", count, health)
            intent.deferrals = count
        return intent.decision

    async def start_intent(self, intent_id: str, req: StartRequest) -> dict[str, str]:
        await self.check_available()
        intent = self._intent(intent_id)
        occupant = self.state.op_for_slot(req.slot)
        if intent.finished or (intent.started is not None and intent.started != req):
            raise HTTPException(409, "intent has already started or finished")
        if occupant not in (None, intent_id):
            raise HTTPException(409, "slot is occupied")
        if intent.decision.action not in ("run_now", "narrow"):
            raise HTTPException(409, "intent has no launch decision")
        if req.footprint is not None and req.footprint.partitions != intent.decision.footprint.partitions:
            raise HTTPException(409, "launch footprint differs from decision")
        intent.started = req
        self.state.assign_slot(req.slot, intent_id, intent.request.op_type)
        return {"status": "running"}

    async def heartbeat(self, intent_id: str, req: Heartbeat) -> Response:
        await self.check_available()
        intent = self._intent(intent_id)
        if intent.started is None or intent.finished:
            raise HTTPException(409, "intent is not running")
        if intent.progress is None or req.at >= intent.progress.at:
            intent.progress = req
        return Response(status_code=204)

    async def finish_intent(self, intent_id: str, req: FinishRequest) -> dict[str, str]:
        await self.check_available()
        intent = self._intent(intent_id)
        if intent.finished is not None and intent.finished != req:
            raise HTTPException(409, "intent has already finished")
        intent.finished = req
        if intent.started is not None and self.state.op_for_slot(intent.started.slot) == intent_id:
            self.state.release_slot(intent.started.slot)
        return {"status": "finished"}

    async def set_policy(self, req: PolicyConfig) -> dict[str, str]:
        await self.check_available()
        if self.run is not None:
            raise HTTPException(409, "run is active")
        self.default_settings = self._settings(req)
        return {"policy": req.policy}

    async def risk(self, namespace: str, table: str, op_type: OpType = "rewrite_data",
                   duration_s: FiniteFloat = 300) -> dict[str, object]:
        await self.check_available()
        name, at = f"{namespace}.{table}", time.time()
        state = self.state.tables.get(name)
        window_s = (self.run_settings if self.run is not None else
                    self.default_settings).reactive.recent_window_s
        latest: dict[str, float] = {}
        counts: dict[str, Counter[str]] = defaultdict(Counter)
        if state is not None:
            for row in state.commits:
                if at - window_s <= row.t < at and row.available_at <= at:
                    for part in row.partitions:
                        counts[part][row.op_class] += 1
                        latest[part] = max(row.t, latest.get(part, row.t))
        partitions = [{"partition": p, "last_commit_at": latest[p],
                       "lambda_by_class": {c: n / window_s for c, n in counts[p].items()}}
                      for p in sorted(counts)]
        return {"table": name, "at": at, "op_type": op_type,
                "duration_s": duration_s, "partitions": partitions}
