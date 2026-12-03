"""Table health samples (FR-RUN-6, tz/06 step 3.7) and history size of the table.

Within the coverage window set by `health_sample_interval_s`:
  * table_health — per partition: data files, small data files (< 32 MiB), delete files
    (position/equality deletes and DVs), bytes; from PyIceberg manifests of one metadata version;
  * table_meta — number of snapshots and bytes of the current metadata.json (S3 object size):
    the quantities of the NFR-1 applicability bound (ADR-008, review S2-R4-02).
The last per-partition sample is also the state for the selectors small_files_topn and
delete_files_topn.
"""
from __future__ import annotations

import io
import multiprocessing
import os
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import pairwise
from typing import Any

from capl.debt import ONE_MIB
from runner.db import DB
from runner.env import Env
from runner.intents import partition_str
from runner.ops.executor import load_table_state

SMALL_FILE_BYTES = 32 * 1024 * 1024
DECODER_PROCESSES = 2
UTC = timezone.utc  # noqa: UP017 — runner image is Python 3.10


def s3_object_size(env: Env, location: str) -> int:
    import pyarrow.fs as pafs
    fs = pafs.S3FileSystem(endpoint_override=env.s3_endpoint, scheme="http",
                           access_key=_aws("AWS_ACCESS_KEY_ID"), secret_key=_aws("AWS_SECRET_ACCESS_KEY"),
                           region=_aws("AWS_REGION", "us-east-1"))
    info = fs.get_file_info(location.removeprefix("s3://").removeprefix("s3a://"))
    return int(info.size or 0)


def _aws(name: str, default: str = "") -> str:
    import os
    return os.environ.get(name, default)


class HealthSampler:
    def __init__(self, spark: Any, env: Env, db: DB, run_id: str, table: str, interval_s: float
                 ) -> None:
        self.spark, self.env, self.db = spark, env, db
        self.run_id, self.table, self.interval_s = run_id, table, interval_s
        # Schedule acquisitions ahead of the coverage deadline. The observed
        # interval is checked between completed samples and includes network IO.
        self.acquisition_interval_s = interval_s - min(2.0, interval_s / 10)
        self._stats: dict[str, dict[str, int]] = {}
        self._stats_at = 0.0
        self._available_at: datetime | None = None
        self._sample_started_monotonic = 0.0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thr: threading.Thread | None = None
        self.n = 0
        self.errors: list[str] = []
        self.sample_times: list[datetime] = []
        self.metadata_locations: set[str] = set()
        self._manifest_cache: dict[str, dict[str, dict[str, int]]] = {}
        self._decoder_pool: ProcessPoolExecutor | None = None
        self.max_snapshots = 0
        self.max_metadata_bytes = 0

    def sample(self) -> None:
        # One immutable metadata location ties file statistics and table size to one state.
        # No Spark job can wait behind the workload and backdate a later REST response.
        with self._lock:
            self._sample_started_monotonic = time.monotonic()
            started = datetime.now(UTC)
            st = load_table_state(self.env, self.table)
            observed = datetime.now(UTC)
            stats = inspect_partition_files(self.env, st.metadata_location, self._manifest_cache,
                                            self._decoder_pool)
            mb = s3_object_size(self.env, st.metadata_location)
            finished = datetime.now(UTC)
            self.n += 1
            self._stats, self._stats_at = stats, time.monotonic()
            self._available_at = finished
            self.sample_times.append(finished)
            self.metadata_locations.add(st.metadata_location)
            provenance = {"sample_started_at": started, "metadata_observed_at": observed,
                          "at": finished, "current_snapshot_id": st.current_snapshot_id,
                          "metadata_location": st.metadata_location}
            self.db.insert_many("table_health", [
                {"run_id": self.run_id, "table_name": self.table, "partition": p,
                 **provenance, **v} for p, v in stats.items()])
            self.max_snapshots = max(self.max_snapshots, len(st.snapshots))
            self.max_metadata_bytes = max(self.max_metadata_bytes, mb)
            self.db.insert_many("table_meta", [{
                "run_id": self.run_id, "table_name": self.table, **provenance,
                "snapshots": len(st.snapshots), "metadata_bytes": mb}])

    def partition_stats(self, max_age_s: float = 30.0) -> dict[str, dict[str, int]]:
        if time.monotonic() - self._stats_at > max_age_s:
            self.sample()
        return dict(self._stats)

    def observation(self) -> tuple[dict[str, dict[str, int]], datetime | None]:
        with self._lock:
            return dict(self._stats), self._available_at

    def _loop(self) -> None:
        deadline = (self._sample_started_monotonic or time.monotonic()) + self.acquisition_interval_s
        while not self._stop.wait(max(0.0, deadline - time.monotonic())):
            try:
                self.sample()
            except Exception as exc:
                self.errors.append(repr(exc)[:500])
            deadline += self.acquisition_interval_s

    def start(self) -> None:
        self._start_decoder_pool()
        from pyspark import InheritableThread
        self._thr = InheritableThread(target=self._loop, name="health", daemon=True)
        self._thr.start()

    def _start_decoder_pool(self) -> None:
        # Spawn fresh interpreters: never fork a process containing the Spark JVM.
        # Decode CPU must not contend for the collector's GIL with stream freshness.
        if self._decoder_pool is None:
            self._decoder_pool = ProcessPoolExecutor(DECODER_PROCESSES,
                                                     mp_context=multiprocessing.get_context('spawn'))
            ready = [self._decoder_pool.submit(os.getpid) for _ in range(DECODER_PROCESSES)]
            for task in ready:
                task.result()

    def stop(self) -> None:
        self._stop.set()
        if self._thr is not None:
            self._thr.join(timeout=120)
            if self._thr.is_alive():
                raise RuntimeError('Health sampler did not stop within 120 seconds')

    def close(self) -> None:
        try:
            self.stop()
        finally:
            pool, self._decoder_pool = self._decoder_pool, None
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)


def inspect_partition_files(env: Env, metadata_location: str,
                            manifest_cache: dict[str, dict[str, dict[str, int]]] | None = None,
                            decoder_pool: ProcessPoolExecutor | None = None
                            ) -> dict[str, dict[str, int]]:
    """Read live manifest entries without submitting work to the measured Spark cluster."""
    from pyiceberg.table import StaticTable
    table = StaticTable.from_metadata(metadata_location, properties={
        "s3.endpoint": f"http://{env.s3_endpoint.removeprefix('http://')}",
        "s3.access-key-id": _aws("AWS_ACCESS_KEY_ID"),
        "s3.secret-access-key": _aws("AWS_SECRET_ACCESS_KEY"),
        "s3.region": _aws("AWS_REGION", "us-east-1"),
    })
    cache = manifest_cache if manifest_cache is not None else {}
    snapshot = table.current_snapshot()
    if snapshot is None:
        return {}
    manifests = snapshot.manifests(table.io)
    missing = [m for m in manifests if m.manifest_path not in cache]

    def read_manifest(manifest: Any) -> bytes:
        with table.io.new_input(manifest.manifest_path).open() as source:
            return source.read()

    # Manifest paths are immutable. Cache only their aggregates, never table/current
    # metadata or the snapshot manifest list. Dropped manifests disappear from the sum.
    if missing:
        # Release the readers before decoding. Batching avoids a separate pool
        # round-trip for each new manifest when a rewrite publishes dozens at once.
        with ThreadPoolExecutor(8) as pool:
            payloads = list(pool.map(read_manifest, missing))
        chunksize = (len(payloads) + DECODER_PROCESSES - 1) // DECODER_PROCESSES
        decoded = (map(_partition_file_stats, payloads) if decoder_pool is None else
                   decoder_pool.map(_partition_file_stats, payloads, chunksize=chunksize))
        cache.update(zip((m.manifest_path for m in missing), decoded, strict=True))
    stats: dict[str, dict[str, int]] = {}
    for manifest in manifests:
        for part, counts in cache[manifest.manifest_path].items():
            value = stats.setdefault(part, _empty_file_stats())
            for key, count in counts.items():
                value[key] += count
    return stats


def _empty_file_stats() -> dict[str, int]:
    return dict(data_files=0, small_files=0, delete_files=0, total_bytes=0, data_bytes=0,
                sub_mib_files=0)


def _partition_file_stats(payload: bytes) -> dict[str, dict[str, int]]:
    """Pure CPU work; process workers receive bytes, never Spark, FileIO, DB or a cache."""
    import fastavro
    grouped: dict[str, dict[str, int]] = {}
    labels: dict[tuple[Any, Any], str] = {}
    for entry in fastavro.reader(io.BytesIO(payload)):
        if entry['status'] not in (0, 1, 2):
            raise ValueError('Unknown manifest entry status')
        if entry['status'] == 2:
            continue  # DELETED; EXISTING=0 and ADDED=1 are live in this manifest.
        file = entry['data_file']
        if file['content'] not in (0, 1, 2):
            raise ValueError('Unknown manifest file content')
        part = file['partition']
        key = (part['dt'], part['key_bucket'])
        label = labels.get(key)
        if label is None:
            label = labels[key] = partition_str(*key)
        v = grouped.setdefault(label, _empty_file_stats())
        size = int(file['file_size_in_bytes'])
        if int(file['content']) == 0:
            v['data_files'] += 1
            v['small_files'] += size < SMALL_FILE_BYTES
            v['sub_mib_files'] += size < ONE_MIB
            v['data_bytes'] += size
        else:
            v['delete_files'] += 1
        v['total_bytes'] += size
    return grouped



def health_coverage(times: list[datetime], started: datetime, finished: datetime,
                    interval_s: float) -> dict[str, Any]:
    """Check acquisitions, including both edges. One second is scheduling/IO jitter,
    not a replacement sampling period; a missed 30-second interval still fails.
    """
    points = sorted(times)
    gaps = [(b - a).total_seconds() for a, b in pairwise(points)]
    if points:
        gaps += [max(0.0, (points[0] - started).total_seconds()),
                 max(0.0, (finished - points[-1]).total_seconds())]
    limit = interval_s + 1.0
    return {"ok": bool(points) and max(gaps, default=0.0) <= limit,
            "samples": len(points), "interval_s": interval_s, "jitter_budget_s": 1.0,
            "max_gap_s": max(gaps, default=None),
            "missed_intervals": sum(g > limit for g in gaps), "gaps_s": gaps}


def validate_health_rows(rows: list[dict[str, Any]], mutations: list[dict[str, Any]],
                         started: datetime, finished: datetime, interval_s: float) -> dict[str, Any]:
    """Recompute coverage and causal timestamps from raw DB/export rows."""
    created = {int(m['new_snapshot_id']): m['forwarded_at'] for m in mutations
               if m.get('new_snapshot_id') is not None}
    invalid = []
    for row in rows:
        begin, observed, end = (row.get(k) for k in ('sample_started_at', 'metadata_observed_at', 'at'))
        sid = row.get('current_snapshot_id')
        if (begin is None or observed is None or end is None or not begin <= observed <= end
                or (sid in created and observed < created[sid]) or not row.get('metadata_location')):
            invalid.append(str(row.get('at')))
    coverage = health_coverage([r['at'] for r in rows], started, finished, interval_s)
    return {**coverage, 'ok': coverage['ok'] and not invalid, 'invalid_timestamps': invalid}
