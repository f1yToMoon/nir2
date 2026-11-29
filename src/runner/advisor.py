"""Launch API client. The runner executes the original footprint on advisor failure."""
from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import requests

from runner.env import Env


@dataclass
class LaunchPlan:
    requested: list[str]
    selected: list[str]
    part_bytes: dict[str, int]
    action: str = "run_now"
    deferrals: int = 0
    decision_id: str | None = None
    registered: bool = False
    finished: bool = False

    @property
    def bytes_est(self) -> int:
        return sum(self.part_bytes.get(p, 0) for p in self.selected)


class AdvisorClient:
    def __init__(self, env: Env) -> None:
        self.env = env
        self.run_id: str | None = None
        self.errors: list[dict[str, str]] = []

    def _post(self, path: str, body: dict[str, Any] | None, timeout_s: float = 2) -> requests.Response:
        response = requests.post(f"{self.env.advisor_uri}/v1/{path}", json=body, timeout=timeout_s)
        response.raise_for_status()
        return response

    def _failure(self, phase: str, exc: Exception, op_id: str | None = None) -> None:
        self.errors.append({"phase": phase, "op_id": op_id or "", "error": repr(exc)})

    def start_run(self, req: dict[str, Any]) -> None:
        try:
            self._post("runs", req)
            self.run_id = req["run_id"]
        except requests.RequestException as exc:
            self._failure("start_run", exc)

    def finish_run(self) -> None:
        if self.run_id is None:
            return
        try:
            self._post(f"runs/{self.run_id}/finish", None, timeout_s=120)
            self.run_id = None
        except requests.RequestException as exc:
            self._failure("finish_run", exc)

    def decide(self, req: dict[str, Any], part_bytes: dict[str, int],
               health: Callable[[], dict[str, Any] | None]) -> LaunchPlan:
        original = list(req["footprint"]["partitions"])
        plan = LaunchPlan(original, original, part_bytes)
        if self.run_id is None:
            return plan
        op_id = req["op_id"]
        try:
            decision = self._post("intents", req).json()
            plan.registered = True
            while decision["action"] == "delay":
                retry_at = float(decision["retry_at"])
                if retry_at > req["sla_deadline"]:
                    raise ValueError("advisor delay exceeds launch deadline")
                time.sleep(max(0.0, retry_at - time.time()))
                plan.deferrals += 1
                decision = self._post(f"intents/{op_id}/reevaluate", health()).json()
            action = decision["action"]
            selected = list(decision["footprint"]["partitions"])
            unchanged = action == "run_now" and selected == original
            narrowed = (action == "narrow" and req["narrowable"] and selected
                        and set(selected) < set(original) and len(set(selected)) == len(selected))
            skipped = action == "skip" and req["narrowable"] and not selected
            if not (unchanged or narrowed or skipped):
                raise ValueError("decision has an invalid footprint")
            plan.action, plan.selected = action, selected
            plan.decision_id = str(decision["decision_id"])
        except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
            self._failure("decision", exc, op_id)
        return plan

    def start_op(self, plan: LaunchPlan, op_id: str, slot: str, started: datetime) -> bool:
        if not plan.registered or plan.decision_id is None:
            return False
        try:
            self._post(f"intents/{op_id}/start", {
                "slot": slot, "started_at": started.timestamp(), "spark_job_group": op_id,
                "footprint": {"partitions": plan.selected},
            })
            return True
        except requests.RequestException as exc:
            self._failure("start", exc, op_id)
            return False

    @contextlib.contextmanager
    def heartbeat(self, op_id: str, spark: Any, cost: Any, interval_s: float,
                  started: bool) -> Iterator[None]:
        if not started:
            yield
            return
        stop = threading.Event()

        def report() -> None:
            tracker = spark.sparkContext.statusTracker()
            while not stop.wait(interval_s):
                try:
                    stages = set()
                    for job_id in cost.job_ids(op_id):
                        job = tracker.getJobInfo(job_id)
                        if job is not None:
                            stages.update(job.stageIds)
                    info = [tracker.getStageInfo(stage) for stage in stages]
                    total = sum(s.numTasks for s in info if s is not None)
                    done = sum(s.numCompletedTasks for s in info if s is not None)
                    self._post(f"intents/{op_id}/heartbeat", {
                        "at": time.time(), "progress": min(1.0, done / total) if total else 0,
                        "tasks_done": done, "tasks_total": total,
                    })
                except Exception as exc:
                    self._failure("heartbeat", exc, op_id)

        thread = threading.Thread(target=report, daemon=True, name=f"heartbeat-{op_id}")
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()

    def finish_op(self, plan: LaunchPlan, row: dict[str, Any]) -> None:
        if not plan.registered or plan.finished:
            return
        op_id = row["op_id"]
        data = {key: row.get(key) for key in (
            "outcome", "attempts", "cpu_ms", "run_ms", "bytes_written", "snapshot_id",
            "error_class", "error_message",
        )}
        for key in ("commit_requested_at", "finished_at"):
            data[key] = row[key].timestamp() if row.get(key) is not None else None
        try:
            self._post(f"intents/{op_id}/finish", data)
            plan.finished = True
        except requests.RequestException as exc:
            self._failure("finish", exc, op_id)
