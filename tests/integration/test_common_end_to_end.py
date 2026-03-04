from __future__ import annotations

import gzip
import io
import json
import threading
import time
from pathlib import Path
import sys
from typing import Any, Dict, Iterable, Mapping, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.base_connector import BaseConnector
from data.ingest.common.chunker import Chunker
from data.ingest.common.checkpoint import Checkpoint
from data.ingest.common.dedupe import Dedupe
from data.ingest.common.dlq import DLQ
from data.ingest.common.metrics import Metrics
from data.ingest.common.rate_limiter import Pacer, TokenBucket
from data.ingest.common.tests.storage_mem import MemStorage
from data.ingest.common.uid import build_uid
from data.ingest.common.watermark import Watermark
from data.ingest.common.writer import Writer
from data.ingest.common.ws_client import WSClient


class MemKV:
    """Tiny in-memory KV used by Checkpoint."""
    def __init__(self) -> None:
        self.store: Dict[str, bytes] = {}

    def get(self, key: str) -> Optional[bytes]:
        return self.store.get(key)

    def put_atomic(self, key: str, value: bytes) -> None:
        self.store[key] = bytes(value)


class FakeTransport:
    """Scripted transport so WSClient sees deterministic sessions."""
    def __init__(self, sessions: Iterable[list[Any]]):
        self._sessions = [list(frames) for frames in sessions]
        self._session_index = -1
        self._current_frames: list[Any] = []
        self.sent_payloads: list[Mapping[str, Any]] = []

    def open(self, url: str, headers: Mapping[str, str]) -> None:
        if not self._sessions:
            raise RuntimeError("no more sessions")
        self._session_index += 1
        self._current_frames = self._sessions.pop(0)

    def send_json(self, payload: Mapping[str, Any]) -> None:
        self.sent_payloads.append(dict(payload))
        if self._session_index == 0:
            assert payload.get("op") == "sub"
        elif self._session_index == 1:
            assert payload.get("op") == "res"
            assert payload.get("cursor") == 2

    def recv(self, timeout_s: float) -> Optional[bytes]:
        if not self._current_frames:
            return None
        frame = self._current_frames.pop(0)
        if frame == "__MALFORMED__":
            return b'{"bad": '
        if frame == "__CLOSE__":
            return b""
        if frame == "__IDLE__":
            self._current_frames.insert(0, "__IDLE__")
            return None
        return json.dumps(frame).encode("utf-8")

    def send_ping(self) -> None:
        pass

    def recv_pong(self, timeout_s: float) -> bool:
        return True

    def close(self) -> None:
        pass

    def status(self) -> Mapping[str, Any]:
        return {"http_code": 101}


class MetricsAdapter:
    """Translates BaseConnector's dotted metric names onto Metrics sink."""
    NAME_MAP = {
        "ingest.errors_total": "ingest_errors_total",
        "ingest.flush_seconds": "ingest_flush_seconds",
        "ingest.event_lag_ms": "ingest_event_lag_ms",
        "ingest.heartbeat_ms": "ingest_heartbeat",
        "ingest.flush_rows": "ingest_rows_total",
    }

    def __init__(self, sink: Metrics):
        self._sink = sink

    def incr(self, name: str, value: float = 1.0, tags: Optional[Mapping[str, Any]] = None) -> None:
        mapped = self.NAME_MAP.get(name, name.replace(".", "_"))
        reason = None
        if tags:
            reason = tags.get("reason") or tags.get("class")
        self._sink.inc(mapped, value=value, reason=reason)

    def gauge(self, name: str, value: float, tags: Optional[Mapping[str, Any]] = None) -> None:
        mapped = self.NAME_MAP.get(name, name.replace(".", "_"))
        self._sink.set(mapped, value)

    def histogram(self, name: str, value: float, tags: Optional[Mapping[str, Any]] = None) -> None:
        mapped = self.NAME_MAP.get(name, name.replace(".", "_"))
        self._sink.observe(mapped, value)


class _WSClientAdapter:
    def __init__(self, ws_client: WSClient):
        self._client = ws_client

    def fetch(self) -> Iterable[Any]:
        return self._client.read()

    def cursor(self) -> Optional[int]:
        return self._client.cursor()

    def stop(self) -> None:
        self._client.close()


FRAME_MAP = {
    "event_time": "t",
    "symbol": "s",
    "price": "p",
    "size": "q",
    "vendor_trade_id": "id",
    "vendor_seq": "seq",
}


class DemoWSConnector(BaseConnector):
    """Minimal connector glue that wires WSClient into BaseConnector."""
    def __init__(
        self,
        *,
        name: str,
        source: str,
        dataset: str,
        connector_id: str,
        ws_client: WSClient,
        writer: Writer,
        checkpoint: Checkpoint,
        chunker: Chunker,
        deduper: Dedupe,
        watermark: Watermark,
        dlq: DLQ,
        metrics_sink: Metrics,
        metrics_adapter: MetricsAdapter,
        now_ms_callable,
    ):
        self._frame_map = dict(FRAME_MAP)
        self._ts_scale = "ms"
        self._dlq = dlq
        self._metrics_sink = metrics_sink
        adapter = _WSClientAdapter(ws_client)
        super().__init__(
            name=name,
            source=source,
            dataset=dataset,
            connector_id=connector_id,
            client=adapter,
            writer=writer,
            checkpoint=checkpoint,
            uid_builder=build_uid,
            chunker=chunker,
            deduper=deduper,
            watermark=watermark,
            metrics=metrics_adapter,
            now_ms_callable=now_ms_callable,
            git_sha="test-sha",
            flush_backoff_seconds=0.0,
        )

    def parse(self, raw: Mapping[str, Any]) -> Optional[Mapping[str, Any]]:
        if raw.get("type") in {"heartbeat", "ping", "pong"}:
            return None
        try:
            event_val = raw[self._frame_map["event_time"]]
            event_int = int(event_val)
        except Exception:
            self._write_dlq(raw, "bad_type")
            return None
        event_ns = event_int * 1_000_000
        symbol = raw.get(self._frame_map["symbol"])
        price = raw.get(self._frame_map["price"])
        size = raw.get(self._frame_map["size"])
        if symbol is None or price is None or size is None:
            self._write_dlq(raw, "missing_field")
            return None
        record = {
            "event_time_ns": event_ns,
            "symbol": symbol,
            "venue": "TESTVENUE",
            "price": price,
            "size": size,
        }
        vendor_trade_id = raw.get(self._frame_map["vendor_trade_id"])
        if vendor_trade_id is None:
            self._write_dlq(raw, "missing_field")
            return None
        record["vendor_trade_id"] = vendor_trade_id
        return record

    def _write_dlq(self, raw: Mapping[str, Any], reason: str) -> None:
        try:
            self._dlq.write({"frame": dict(raw)}, reason=reason)
            self._metrics_sink.inc("ingest_dlq_rows_total", reason=reason)
        except Exception:
            pass

    def _record_flush_metrics(self, meta_out: Mapping[str, Any], start_ms: int) -> None:
        payload_bytes = int(meta_out.get("payload_bytes", 0))
        self._metrics_sink.inc("ingest_flush_total")
        if payload_bytes:
            self._metrics_sink.inc("ingest_bytes_total", value=payload_bytes)
        super()._record_flush_metrics(meta_out, start_ms)


def _read_jsonl_gz(blob: bytes) -> list[dict]:
    """Helper to decode Writer/DLQ payloads for assertions."""
    buf = io.BytesIO(blob)
    with gzip.GzipFile(fileobj=buf, mode="rb") as fh:
        return [json.loads(line) for line in fh.readlines()]


def wait_until(condition, timeout=5.0):
    """Best-effort polling helper since the connector runs in a thread."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return False


def test_common_end_to_end():
    now = {"t": 1.0}
    sleeps: list[float] = []

    def clock() -> float:
        return now["t"]

    def sleeper(dt: float) -> None:
        assert dt >= 0
        sleeps.append(dt)
        now["t"] += dt

    storage = MemStorage()
    kv = MemKV()
    writer = Writer(storage, lake_uri="mem://lake", source="TEST", dataset="TRADES")
    checkpoint = Checkpoint(kv, key="ingest/TEST/TRADES/test")
    chunker = Chunker(max_rows=2, max_bytes=1 << 20, max_seconds=3600)
    dedupe = Dedupe(window_size=1000, bloom_bits_per_key=8)
    watermark = Watermark(min_samples=1, late_threshold_ms=5000)
    metrics_sink = Metrics(default_labels=("TEST", "TRADES", "CONN1"))
    metrics_adapter = MetricsAdapter(metrics_sink)
    dlq = DLQ(
        storage,
        lake_uri="mem://lake",
        dataset="TRADES",
        max_rows=10,
        clock=clock,
    )

    bucket = TokenBucket(rate_per_sec=1, burst=1, clock=clock)
    pacer = Pacer(bucket, min_interval_s=0.0)

    sessions = [
        [
            {"type": "heartbeat"},
            {"t": 1000, "s": "SYM", "p": "0.42", "q": 5, "id": "a", "seq": 1, "cursor": 1},
            {"t": 1200, "s": "SYM", "p": "0.41", "q": 3, "id": "b", "seq": 2, "cursor": 2},
            {"t": 1200, "s": "SYM", "p": "0.41", "q": 3, "id": "b", "seq": 2, "cursor": 2},
            "__MALFORMED__",
            "__CLOSE__",
        ],
        [
            {"t": 1500, "s": "SYM", "p": "0.41", "q": 2, "id": "c", "seq": 3, "cursor": 3},
            {"t": 1600, "s": "SYM", "p": "0.40", "q": 1, "seq": 4, "cursor": 4},
            {"t": 1700, "s": "SYM", "p": "0.39", "q": 4, "id": "d", "seq": 4, "cursor": 4},
            "__IDLE__",
        ],
    ]
    transport = FakeTransport(sessions)

    def on_event(kind: str, payload: Mapping[str, Any]) -> None:
        if kind == "error" and payload.get("reason") == "bad_json":
            metrics_sink.inc("ingest_errors_total", reason="bad_json")
        if kind == "disconnected" and payload.get("reason") not in {"shutdown"}:
            metrics_sink.inc("ingest_ws_reconnects_total")

    ws_client = WSClient(
        url="wss://test",
        headers={},
        subscribe_msg={"op": "sub"},
        resume_fn=lambda cursor: {"op": "res", "cursor": cursor},
        transport=transport,
        ping_interval_s=10,
        pong_timeout_s=5,
        session_idle_timeout_s=30,
        backoff={"base_s": 1, "max_s": 2, "jitter": False, "factor": 2},
        max_connect_failures=3,
        idle_retries_max=1,
        on_event=on_event,
        clock=clock,
        sleeper=sleeper,
        json_loader=json.loads,
    )

    original_connect_once = ws_client._connect_once

    def paced_connect_once(*args, **kwargs):
        delay = pacer.next_delay_s()
        if delay > 0:
            sleeper(delay)
        pacer.record()
        return original_connect_once(*args, **kwargs)

    ws_client._connect_once = paced_connect_once  # type: ignore[attr-defined]

    connector = DemoWSConnector(
        name="conn1",
        source="TEST",
        dataset="TRADES",
        connector_id="conn1",
        ws_client=ws_client,
        writer=writer,
        checkpoint=checkpoint,
        chunker=chunker,
        deduper=dedupe,
        watermark=watermark,
        dlq=dlq,
        metrics_sink=metrics_sink,
        metrics_adapter=metrics_adapter,
        now_ms_callable=lambda: int(clock() * 1000),
    )

    thread = threading.Thread(target=connector.run_forever, daemon=True)
    thread.start()

    assert wait_until(lambda: len([uri for uri in storage.blobs if "/raw/TEST/TRADES/" in uri]) >= 2)

    connector.shutdown()
    dlq.close()
    thread.join(timeout=2)
    assert not thread.is_alive()

    final_uris = sorted(
        [uri for uri in storage.blobs if "/raw/TEST/TRADES/" in uri and "/_tmp/" not in uri]
    )
    assert len(final_uris) == 2
    all_records = []
    for uri in final_uris:
        blob, _ = storage.blobs[uri]
        all_records.extend(_read_jsonl_gz(blob))
    assert [rec["vendor_trade_id"] for rec in all_records] == ["a", "b", "c", "d"]

    dlq_uris = [uri for uri in storage.blobs if "/raw/_dlq/TRADES/" in uri]
    assert dlq_uris
    dlq_blob, _ = storage.blobs[dlq_uris[0]]
    dlq_records = _read_jsonl_gz(dlq_blob)
    assert dlq_records[0]["frame"]["seq"] == 4

    state = checkpoint.load()
    assert state is not None
    assert state["max_event_time_ns"] == 1_700_000_000
    assert state["last_final_uri"] == final_uris[-1]
    assert state["max_event_time_ns"] >= 1_200_000_000

    snap = metrics_sink.snapshot()
    label = ("TEST", "TRADES", "CONN1")
    assert snap["ingest_flush_total"][label]["value"] == 2
    assert snap["ingest_rows_total"][label]["value"] == 4
    assert snap["ingest_bytes_total"][label]["value"] > 0
    assert snap["ingest_dlq_rows_total"][label]["reasons"]["missing_field"] == 1
    assert snap["ingest_errors_total"][label]["reasons"]["bad_json"] == 1
    assert snap["ingest_ws_reconnects_total"][label]["value"] >= 1
    assert snap["ingest_event_lag_ms"][label]["value"] >= 0
    assert snap["ingest_flush_seconds"][label]["count"] == 2

    assert watermark.watermark_ns() >= 1_500_000_000
    assert watermark.lag_ms(int(clock() * 1000)) >= 0

    assert any(abs(dt - 1.0) < 1e-9 for dt in sleeps)
    assert max(sleeps) <= 2.0

    assert all("/_tmp/" not in uri for uri in storage.blobs)
