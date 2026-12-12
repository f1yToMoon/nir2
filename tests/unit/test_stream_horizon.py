from __future__ import annotations

import json
import sys
from types import SimpleNamespace
from typing import Any

from runner import streaming
from runner.scenario import load


def test_kafka_offered_load_is_bounded_and_seeded(monkeypatch: Any) -> None:
    sc = load("S4_merge_vs_stream_serializable", level="mid")
    stream = sc.streams[0]
    assert sum(streaming.kafka_batches(sc, stream)) == 3_360_000

    sc.warmup_s = 0
    sc.duration_s = 0.3
    stream.rate_events_per_s = 30
    t0 = 100.0

    def offer(*, full_queue: bool, late_last_event: bool = False) -> tuple[dict[str, Any], list[bytes]]:
        at = t0
        sent: list[bytes] = []

        def wait(seconds: float) -> bool:
            nonlocal at
            at += seconds
            return False

        class Producer:
            def __init__(self, _options: dict[str, Any]) -> None:
                pass

            def produce(self, _topic: str, payload: bytes, *, key: bytes) -> None:
                assert key
                if full_queue:
                    raise BufferError
                assert at < t0 + sc.duration_s
                sent.append(payload)
                if late_last_event and len(sent) == 9:
                    wait(0.11)

            def poll(self, seconds: float) -> None:
                wait(seconds)

            def flush(self, _timeout_s: float) -> int:
                return 0

        monkeypatch.setitem(sys.modules, "confluent_kafka", SimpleNamespace(Producer=Producer))
        monkeypatch.setattr(streaming, "time", SimpleNamespace(monotonic=lambda: at, time=lambda: at))
        feed = streaming.KafkaFeed(SimpleNamespace(kafka="mock"), sc, stream, 0, "test", 11)
        monkeypatch.setattr(feed._stop, "wait", wait)
        feed._loop(t0)
        return feed.summary(), sent

    result, sent = offer(full_queue=False)
    assert result["ok"] and result["planned"] == result["produced"] == 9
    assert len({json.loads(row)["event_id"] for row in sent}) == 9
    assert offer(full_queue=False) == (result, sent)
    short, discarded = offer(full_queue=True)
    assert not short["ok"] and short["planned"] == 9 and discarded == []
    late, _ = offer(full_queue=False, late_last_event=True)
    assert late["produced"] == late["planned"] and not late["ok"]
