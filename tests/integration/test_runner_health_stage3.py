"""Health is independent of Spark's workload queue and pinned to one metadata file."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import pytest

from runner import health
from runner.env import REPO, Env
from runner.metadata import capture_metadata_versions, verify_metadata_inventory
from runner.ops.executor import load_table_state
from runner.slots import build_session

UTC = timezone.utc  # noqa: UP017 — runner image is Python 3.10


@pytest.mark.parametrize('format_version', [2, 3])
def test_stage3_health_native_metadata(format_version: int, monkeypatch: pytest.MonkeyPatch) -> None:
    stamp = time.time_ns()
    rid = f'health-native-v{format_version}-{stamp}'
    env = Env()
    spark = build_session(env, rid, rid, n_slots=0)
    name = f'stage3_it.health_{stamp}'
    table = f'lake.{name}'
    out = REPO / 'results/stage-3' / os.environ.get('STAGE3_HEALTH_NAME', rid) / f'v{format_version}'
    out.mkdir(parents=True, exist_ok=False)
    started = datetime.now(UTC)
    result: dict[str, Any] = {}
    sampler = None

    class DB:
        def __init__(self) -> None:
            self.rows: dict[str, list[Any]] = {}

        def insert_many(self, table: str, rows: list[Any]) -> None:
            self.rows[table] = rows

    class ForbiddenSpark:
        def sql(self, *_: Any) -> None:
            raise AssertionError('Health must not submit Spark jobs')

    try:
        spark.sql('CREATE NAMESPACE IF NOT EXISTS lake.stage3_it')
        spark.sql(f"CREATE TABLE {table} (event_id BIGINT,key BIGINT,dt DATE) "
                  "USING iceberg PARTITIONED BY (dt,bucket(8,key)) TBLPROPERTIES "
                  f"('format-version'='{format_version}','write.delete.mode'='merge-on-read')")
        spark.sql(f"INSERT INTO {table} SELECT id,97,DATE '2026-11-01' FROM range(10)")
        spark.sql(f'DELETE FROM {table} WHERE event_id=1')
        st = load_table_state(env, name)
        def spark_reference() -> dict[str, dict[str, int]]:
            reference: dict[str, dict[str, int]] = {}
            for row in spark.sql(f'SELECT * FROM {table}.files').collect():
                part = row['partition']
                label = f"dt={part['dt']}/key_bucket={part['key_bucket']}"
                v = reference.setdefault(label, dict(data_files=0, small_files=0,
                                                     delete_files=0, total_bytes=0,
                                                     data_bytes=0, sub_mib_files=0))
                size = row['file_size_in_bytes']
                v['data_files'] += row['content'] == 0
                v['small_files'] += row['content'] == 0 and size < health.SMALL_FILE_BYTES
                v['sub_mib_files'] += row['content'] == 0 and size < 2**20
                v['data_bytes'] += size if row['content'] == 0 else 0
                v['delete_files'] += row['content'] != 0
                v['total_bytes'] += size
            return reference

        expected = spark_reference()
        assert sum(v['delete_files'] for v in expected.values()) > 0
        inspect_files = health.inspect_partition_files
        concurrent: dict[str, Any] = {}

        def commit_then_read(env: Env, location: str, cache: Any,
                             decoder_pool: Any = None) -> dict[str, dict[str, int]]:
            assert location == st.metadata_location
            spark.sql(f"INSERT INTO {table} VALUES (11,98,DATE '2026-11-02')")
            concurrent['state'] = load_table_state(env, name)
            return inspect_files(env, location, cache, decoder_pool)

        monkeypatch.setattr(health, 'inspect_partition_files', commit_then_read)
        db = DB()
        sampler = health.HealthSampler(ForbiddenSpark(), env, db, rid, name, 30)
        sampler._start_decoder_pool()
        sampler.sample()
        meta = db.rows['table_meta'][0]
        assert meta['current_snapshot_id'] == st.current_snapshot_id
        assert meta['current_snapshot_id'] != concurrent['state'].current_snapshot_id
        assert sampler.partition_stats() == expected
        assert meta['sample_started_at'] <= meta['metadata_observed_at'] <= meta['at']
        import fastavro
        assert sampler._manifest_cache
        with monkeypatch.context() as patch:
            def forbid_reread(*_args: Any, **_kwargs: Any) -> Any:
                raise AssertionError('An immutable cached manifest was read again')
            patch.setattr(fastavro, 'reader', forbid_reread)
            assert inspect_files(env, st.metadata_location, sampler._manifest_cache) == expected
        with monkeypatch.context() as patch:
            patch.setattr(fastavro, 'reader', forbid_reread)
            fresh = inspect_files(env, concurrent['state'].metadata_location, sampler._manifest_cache,
                                  sampler._decoder_pool)
        assert fresh == spark_reference() and fresh != expected
        assert sum(v['data_files'] for v in fresh.values()) == (
            sum(v['data_files'] for v in expected.values()) + 1)
        spark.sql(f"DELETE FROM {table} WHERE dt=DATE '2026-11-02'")
        removed = load_table_state(env, name)
        with monkeypatch.context() as patch:
            patch.setattr(fastavro, 'reader', forbid_reread)
            after_removal = inspect_files(env, removed.metadata_location, sampler._manifest_cache,
                                          sampler._decoder_pool)
        assert after_removal == spark_reference() == expected
        result.update(after_append=fresh, after_removal=after_removal,
                      cached_manifest_count=len(sampler._manifest_cache))
        inventory = capture_metadata_versions(env, removed, started, out / 'metadata',
                                              sampler.metadata_locations)
        assert inventory['complete']
        assert verify_metadata_inventory(inventory, out / 'metadata')['complete']
        assert inventory['max_metadata_bytes'] >= meta['metadata_bytes']
        result.update(expected=expected, metadata=meta, inventory=inventory,
                      concurrent_snapshot_id=concurrent['state'].current_snapshot_id)
    finally:
        if sampler is not None:
            sampler.close()
        (out / 'native-health.json').write_text(json.dumps(result, default=str, indent=2))
        spark.sql(f'DROP TABLE IF EXISTS {table} PURGE')
        spark.stop()
