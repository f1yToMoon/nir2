"""Collect and replay an independent check of the stand's direct HTTP journal."""
from __future__ import annotations

import argparse
import json
import re
import shutil
from pathlib import Path
from typing import Any

import requests

from runner.db import DB
from runner.env import REPO, Env

EXPECTED_STATUS = {"property_update": 200, "stale_requirement": 409}


def write_json(path: Path, data: Any) -> None:
    path.write_text(json.dumps(data, indent=2, default=str) + "\n")


def collect(run_id: str, out: Path) -> None:
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", run_id):
        raise ValueError("use a unique lowercase identifier for the control namespace")
    out.mkdir(parents=True)
    env = Env()
    catalog, observer = env.direct_uri, f"{env.direct_observer_uri}/runs/{run_id}"
    path = f"/v1/namespaces/{run_id}/tables/control"
    with requests.Session() as client:
        client.post(f"{catalog}/v1/namespaces", json={"namespace": [run_id]},
                    timeout=15).raise_for_status()
        client.post(f"{catalog}/v1/namespaces/{run_id}/tables", json={
            "name": "control",
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": True, "type": "long"},
            ]},
        }, timeout=15).raise_for_status()
        client.post(observer, timeout=15).raise_for_status()
        attempts = []
        try:
            for kind in EXPECTED_STATUS:
                body = {
                    "requirements": ([{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 1}]
                                     if kind == "stale_requirement" else []),
                    "updates": [{"action": "set-properties", "updates": {f"capl.control.{kind}": "1"}}],
                }
                op_id = f"{run_id}-{kind}"
                response = client.post(catalog + path, json=body, timeout=15, headers={
                    "X-CAPL-Run": run_id, "X-CAPL-Op-Id": op_id, "X-CAPL-Writer": "controlled",
                })
                attempts.append({"kind": kind, "op_id": op_id, "path": path, "request": body,
                                 "http_status": response.status_code, "response": response.json()})
        finally:
            write_json(out / "client.json", {"run_id": run_id, "attempts": attempts})
            closing = client.post(f"{observer}/finish", timeout=30)
            closing.raise_for_status()
            write_json(out / "capture-summary.json", closing.json())
        response = client.get(catalog + path, timeout=15)
        response.raise_for_status()
        write_json(out / "final-metadata.json", response.json())
    shutil.copyfile(REPO / "results/stage-4/direct" / f"{run_id}.jsonl", out / "capture.jsonl")
    db = DB(env.pg_dsn, env.pg_schema)
    try:
        rows = db.query(
            "SELECT op_id, http_status, new_snapshot_id, error_type, observation_source"
            " FROM {s}.commit_attempts WHERE run_id = %s ORDER BY received_at", [run_id])
    finally:
        db.close()
    write_json(out / "db-attempts.json", rows)


def compare(client: dict[str, Any], capture: list[dict[str, Any]], db: list[dict[str, Any]],
            summary: dict[str, Any]) -> None:
    attempts = client["attempts"]
    if {r["kind"]: r["http_status"] for r in attempts} != EXPECTED_STATUS:
        raise ValueError("client did not observe the expected 200 and 409")
    by_id = {r["headers"]["x-capl-op-id"]: r for r in capture}
    db_by_id = {r["op_id"]: r for r in db}
    ids = {r["op_id"] for r in attempts}
    if not (len(ids) == len(attempts) == len(capture) == len(db)
            and ids == by_id.keys() == db_by_id.keys()):
        raise ValueError("client, capture and database attempt IDs differ")
    if not (summary["ok"] and summary["attempts"] == len(ids) and summary["snapshots"] == 0):
        raise ValueError("capture summary disagrees with the independent attempt ledger")
    for r in attempts:
        seen, stored = by_id[r["op_id"]], db_by_id[r["op_id"]]
        error = r["response"]["error"]["type"] if r["http_status"] == 409 else None
        if not (seen["headers"]["x-capl-run"] == client["run_id"]
                and seen["path"] == r["path"] and json.loads(seen["request_body"]) == r["request"]
                and seen["request_frame"] < seen["response_frame"]
                and seen["request_epoch_ms"] <= seen["response_epoch_ms"]
                and r["http_status"] == seen["http_status"] == stored["http_status"]
                and error == seen["error_type"] == stored["error_type"]
                and stored["new_snapshot_id"] is None
                and stored["observation_source"] == "direct_capture"):
            raise ValueError(f"attempt does not match the client ledger: {r['op_id']}")


def verify(path: Path) -> dict[str, Any]:
    client = json.loads((path / "client.json").read_text())
    capture = [json.loads(line) for line in (path / "capture.jsonl").read_text().splitlines()]
    summary = json.loads((path / "capture-summary.json").read_text())
    rows = json.loads((path / "db-attempts.json").read_text())
    metadata = json.loads((path / "final-metadata.json").read_text())["metadata"]
    if not (not metadata["snapshots"] and metadata["properties"].get("capl.control.property_update") == "1"
            and "capl.control.stale_requirement" not in metadata["properties"]):
        raise ValueError("table metadata disagrees with the success and rejection seen by the client")
    compare(client, capture, rows, summary)
    rejected = []
    for row in client["attempts"]:
        op_id = row["op_id"]
        missing_capture = [r for r in capture if r["headers"]["x-capl-op-id"] != op_id]
        missing_rows = [r for r in rows if r["op_id"] != op_id]
        try:
            compare(client, missing_capture, missing_rows, {**summary, "attempts": len(missing_rows)})
        except ValueError as exc:
            rejected.append({"op_id": op_id, "http_status": row["http_status"], "error": str(exc)})
        else:
            raise AssertionError(f"missing complete attempt was accepted: {op_id}")
    return {"matched_attempts": len(rows), "statuses": EXPECTED_STATUS,
            "removed_attempts_detected": rejected}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", metavar="RUN_ID")
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    if args.collect:
        collect(args.collect, args.directory)
    print(json.dumps(verify(args.directory), indent=2))


if __name__ == "__main__":
    main()
