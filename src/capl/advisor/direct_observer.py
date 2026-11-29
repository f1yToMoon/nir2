"""Passive commit journal for the stand's direct, cleartext HTTP catalog route."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from fastapi import FastAPI, HTTPException

from capl.config import CaplConfig, load_config
from capl.enricher import Enricher, EnrichJob, S3FootprintReader
from capl.main import s3_properties
from capl.proxy.commit_parser import (
    ParsedCommit,
    PathMatcher,
    parse_table_commit,
    parse_transaction_commit,
    response_error_type,
)
from capl.telemetry import PgTelemetry, ts

FIELDS = ("frame.number", "frame.time_epoch", "ip.src", "http.request.method",
          "http.request.uri", "http.request.line", "http.file_data",
          "http.response.code", "http.request_in")


def first(fields: dict[str, list[str]], name: str) -> str:
    return (fields.get(name) or [""])[0]


def body(fields: dict[str, list[str]]) -> bytes:
    value = first(fields, "http_file_data")
    if not value or value.lstrip().startswith(("{", "[")):
        return value.encode()
    return bytes.fromhex(value)


def tagged_headers(lines: list[str]) -> dict[str, str]:
    selected = {}
    for line in lines:
        name, _, value = line.removesuffix(r"\r\n").partition(":")
        key = name.lower()
        if key.startswith("x-capl-") or key == "idempotency-key":
            selected[key] = value.strip()
    return selected


@dataclass
class Attempt:
    frame: int
    at_ms: float
    peer: str
    path: str
    headers: dict[str, str]
    request_body: bytes
    commits: list[ParsedCommit]


@dataclass
class Capture:
    run_id: str
    proxy_ips: set[str]
    journal: Path
    pending: dict[int, Attempt] = field(default_factory=dict)
    n_attempts: int = 0
    n_snapshots: int = 0
    errors: list[str] = field(default_factory=list)
    closing: bool = False


class DirectObserver:
    def __init__(self, cfg: CaplConfig, journal_dir: Path, port: int, iface: str) -> None:
        self.matcher = PathMatcher(cfg.proxy.commit_path_regex, cfg.proxy.txn_commit_path_regex,
                                   cfg.proxy.metrics_report_path_regex)
        self.telemetry = PgTelemetry(cfg.telemetry.pg_dsn, cfg.telemetry.schema_,
                                     cfg.telemetry.batch_size, cfg.telemetry.flush_interval_s)
        props = s3_properties(cfg, dict(os.environ))
        self.enricher = Enricher(S3FootprintReader(tuple(sorted(props.items()))), self.telemetry, None,
                                 read_deleted_paths_for=cfg.enricher.read_deleted_paths_for)
        self.port, self.iface = port, iface
        self.journal_dir = journal_dir
        self.active: Capture | None = None
        self.ready = asyncio.Event()
        self.process: asyncio.subprocess.Process | None = None
        self.tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        self.journal_dir.mkdir(parents=True, exist_ok=True)
        await self.telemetry.start()
        await self.enricher.start()
        self.process = await asyncio.create_subprocess_exec(
            "tshark", "-l", "-n", "-i", self.iface, "-f", f"tcp port {self.port}",
            "-d", f"tcp.port=={self.port},http",
            "-Y", '(http.request.method == "POST" || http.response.code) && http.request.uri',
            "-T", "ek", *[flag for name in FIELDS for flag in ("-e", name)],
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, limit=16 * 2**20,
        )
        assert self.process.stdout is not None and self.process.stderr is not None
        self.tasks = [
            asyncio.create_task(self._read(self.process.stdout)),
            asyncio.create_task(self._diagnostics(self.process.stderr)),
        ]

    async def stop(self) -> None:
        if self.process is not None and self.process.returncode is None:
            self.process.terminate()
            await self.process.wait()
        await asyncio.gather(*self.tasks)
        await self.enricher.join()
        await self.enricher.stop()
        await self.telemetry.stop()

    async def _diagnostics(self, stderr: asyncio.StreamReader) -> None:
        async for line in stderr:
            message = line.decode(errors="replace").strip()
            if message.startswith("Capturing on"):
                self.ready.set()
            if self.active and ("drop" in message.lower() or "error" in message.lower()):
                self.active.errors.append(message)
            print(message, flush=True)

    async def _read(self, stdout: asyncio.StreamReader) -> None:
        async for raw in stdout:
            active = self.active
            if active is None:
                continue
            try:
                fields = json.loads(raw).get("layers")
                if fields:
                    self.observe(active, fields)
            except (KeyError, ValueError, RuntimeError) as exc:
                active.errors.append(repr(exc))

    def observe(self, active: Capture, fields: dict[str, list[str]]) -> None:
        status_text = first(fields, "http_response_code")
        frame = int(first(fields, "frame_number"))
        at_ms = float(first(fields, "frame_time_epoch")) * 1000
        if status_text:
            status = int(status_text)
            if status < 200:
                return
            request_frame = first(fields, "http_request_in")
            attempt = active.pending.pop(int(request_frame), None) if request_frame else None
            if attempt is not None:
                error_type = response_error_type(body(fields)) if status >= 400 else None
                self._record(active, attempt, at_ms, status, error_type, frame)
            return
        if first(fields, "http_request_method") != "POST":
            return
        headers = tagged_headers(fields.get("http_request_line", []))
        if headers.get("x-capl-run") != active.run_id:
            return
        path = urlsplit(first(fields, "http_request_uri")).path
        match = self.matcher.match("POST", path)
        if match is None or match.kind == "metrics":
            return
        peer = first(fields, "ip_src")
        if not peer or peer in active.proxy_ips:
            raise ValueError(f"direct commit arrived from an unexpected peer: {peer}")
        payload = body(fields)
        commits = (parse_transaction_commit(payload) if match.kind == "transaction"
                   else [parse_table_commit(payload, match)])
        active.pending[frame] = Attempt(frame, at_ms, peer, path, headers, payload, commits)

    def _record(self, active: Capture, attempt: Attempt, end_ms: float, status: int,
                error_type: str | None, response_frame: int) -> None:
        if end_ms < attempt.at_ms:
            raise ValueError("capture response precedes request")
        headers = attempt.headers
        op_id, op_type = headers.get("x-capl-op-id"), headers.get("x-capl-op-type")
        writer, slot = headers.get("x-capl-writer"), headers.get("x-capl-slot")
        with active.journal.open("a") as target:
            target.write(json.dumps({
                "request_frame": attempt.frame, "response_frame": response_frame,
                "peer": attempt.peer, "path": attempt.path, "headers": headers,
                "request_epoch_ms": attempt.at_ms, "response_epoch_ms": end_ms,
                "http_status": status, "request_body": attempt.request_body.decode(),
                "error_type": error_type,
            }) + "\n")
        for c in attempt.commits:
            op_class = op_type or c.op_class
            source = "op_id" if op_type else "body"
            self.telemetry.write("commit_attempts", {
                "run_id": active.run_id, "op_id": op_id or c.op_id, "slot": slot,
                "writer_class": writer, "table_name": c.table,
                "idempotency_key": headers.get("idempotency-key"),
                "received_at": ts(attempt.at_ms), "forwarded_at": ts(attempt.at_ms),
                "responded_at": ts(end_ms), "hold_ms": 0, "http_status": status,
                "base_snapshot_id": c.base_snapshot_id, "new_snapshot_id": c.new_snapshot_id,
                "sequence_number": c.sequence_number, "iceberg_op": c.iceberg_op,
                "op_class": op_class, "op_class_body": c.op_class,
                "op_class_ambiguity": c.ambiguity, "op_class_source": source,
                "summary": c.summary or None, "error_type": error_type,
                "removed_snapshot_ids": list(c.removed_snapshot_ids) or None,
                "observation_source": "direct_capture",
            })
            if 200 <= status < 300 and c.new_snapshot_id is not None and c.manifest_list:
                if not self.enricher.submit(EnrichJob(
                    run_id=active.run_id, table=c.table, snapshot_id=c.new_snapshot_id,
                    parent_snapshot_id=c.parent_snapshot_id, sequence_number=c.sequence_number,
                    manifest_list=c.manifest_list, iceberg_op=c.iceberg_op, op_class=op_class,
                    op_class_source=source, op_id=op_id or c.op_id, writer_class=writer,
                    writer_id=c.flink_job_id or slot or c.summary.get("spark.app.id"),
                    committed_at_ms=end_ms,
                )):
                    active.errors.append(f"enrichment queue full for frame {attempt.frame}")
                active.n_snapshots += 1
            active.n_attempts += 1

    def healthy(self) -> bool:
        return bool(self.ready.is_set() and self.process and self.process.returncode is None
                    and all(not task.done() for task in self.tasks))


def build_app(observer: DirectObserver) -> FastAPI:
    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await observer.start()
        try:
            yield
        finally:
            await observer.stop()

    app = FastAPI(lifespan=lifespan, docs_url=None)

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        if not observer.healthy():
            raise HTTPException(503, "direct observer is unavailable")
        return {"status": "ok"}

    @app.post("/runs/{run_id}")
    async def start_run(run_id: str) -> dict[str, str]:
        await health()
        if observer.active is not None:
            if observer.active.run_id == run_id and not observer.active.closing:
                return {"status": "running"}
            raise HTTPException(409, "a direct run is active")
        if not run_id or any(not (c.isascii() and (c.isalnum() or c in "-_")) for c in run_id):
            raise HTTPException(400, "invalid run identifier")
        try:
            addresses = await asyncio.get_running_loop().getaddrinfo("capl", None, family=socket.AF_INET)
        except socket.gaierror:
            addresses = []
        if observer.active is not None:
            raise HTTPException(409, "a direct run is active")
        journal = observer.journal_dir / (run_id + ".jsonl")
        with journal.open("x"):
            pass
        observer.active = Capture(run_id, {str(r[4][0]) for r in addresses}, journal)
        return {"status": "running"}

    @app.post("/runs/{run_id}/finish")
    async def finish_run(run_id: str) -> dict[str, Any]:
        active = observer.active
        if active is None or active.run_id != run_id:
            raise HTTPException(404, "direct run not active")
        if active.closing:
            raise HTTPException(409, "direct run is already finishing")
        active.closing = True
        try:
            # Packet output is line-buffered. There can still be a final record in the pipe
            # after the corresponding writer has returned to the runner.
            await asyncio.sleep(0.5)
            await observer.enricher.join()
            await observer.telemetry.flush()
            return {
                "ok": observer.healthy() and not (
                    active.pending or active.errors or observer.enricher.failed),
                "attempts": active.n_attempts, "snapshots": active.n_snapshots,
                "not_matched": sorted(active.pending), "errors": active.errors,
                "enrichment_failures": observer.enricher.failed,
            }
        finally:
            observer.active = None

    return app


if __name__ == "__main__":
    config = load_config(os.environ["CAPL_CONFIG"])
    direct = DirectObserver(config, Path(os.environ["DIRECT_JOURNAL_DIR"]),
                            int(os.environ.get("DIRECT_CATALOG_PORT", "8181")), "eth0")
    uvicorn.run(build_app(direct), host="0.0.0.0", port=8191)
