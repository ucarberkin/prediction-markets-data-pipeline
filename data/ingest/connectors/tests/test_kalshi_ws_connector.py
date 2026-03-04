from __future__ import annotations

import json
import threading
import time
from pathlib import Path
import sys
from typing import Any, Dict, Iterable, List, Mapping, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.chunker import Chunker
from data.ingest.common.uid import build_uid
from data.ingest.common.writer import Writer
from data.ingest.common.checkpoint import Checkpoint
from data.ingest.common.ws_client import WSClient, WSProtocolError
from data.ingest.connectors.kalshi_ws_connector import KalshiWSConnector


class ManualClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, duration: float) -> None:
        self.now += duration


class FakeTransport:
    def __init__(self, sessions: List[Dict[str, Any]]):
        self.sessions = list(sessions)
        self.current: Optional[Dict[str, Any]] = None
        self.sent_payloads: List[Mapping[str, Any]] = []

    def open(self, url: str, headers: Mapping[str, str]) -> None:
        if not self.sessions:
            raise RuntimeError("no more sessions")
        session = self.sessions.pop(0)
        self.current = {
            "frames": list(session.get("frames", [])),
            "http_code": session.get("http_code"),
        }

    def send_json(self, payload: Mapping[str, Any]) -> None:
        self.sent_payloads.append(dict(payload))

    def recv(self, timeout_s: float) -> Optional[bytes]:
        if not self.current:
            return None
        frames = self.current["frames"]
        if not frames:
            return None
        frame = frames.pop(0)
        if frame == "__CLOSE__":
            return b""
        return json.dumps(frame).encode("utf-8")

    def send_ping(self) -> None:
        pass

    def recv_pong(self, timeout_s: float) -> bool:
        return True

    def close(self) -> None:
        pass

    def status(self) -> Mapping[str, Any]:
        if not self.current:
            return {}
        return {"http_code": self.current.get("http_code")}


class MemStorage:
    def __init__(self):
        self.blobs: Dict[str, tuple[bytes, Mapping[str, Any]]] = {}

    def put_bytes(self, uri: str, data: bytes, metadata: Optional[Mapping[str, Any]] = None) -> None:
        self.blobs[uri] = (bytes(data), metadata or {})

    def copy(self, src_uri: str, dst_uri: str, metadata: Optional[Mapping[str, Any]] = None) -> None:
        data, meta = self.blobs[src_uri]
        merged = dict(meta)
        if metadata:
            merged.update(metadata)
        self.blobs[dst_uri] = (data, merged)

    def delete(self, uri: str) -> None:
        self.blobs.pop(uri, None)


class MemKV:
    def __init__(self):
        self.store: Dict[str, bytes] = {}

    def get(self, key: str) -> Optional[bytes]:
        return self.store.get(key)

    def put_atomic(self, key: str, value: bytes) -> None:
        self.store[key] = bytes(value)


class MetricsStub:
    def __init__(self):
        self.counters: List[tuple[str, int, Mapping[str, Any]]] = []

    def incr(self, name: str, value: int = 1, tags: Optional[Mapping[str, Any]] = None) -> None:
        self.counters.append((name, value, tags or {}))


class DLQStub:
    def __init__(self):
        self.records: List[Mapping[str, Any]] = []

    def write(self, payload: Mapping[str, Any]) -> None:
        self.records.append(payload)


def make_ws_client(sessions: List[Dict[str, Any]]) -> tuple[WSClient, FakeTransport]:
    transport = FakeTransport(sessions)
    clock = ManualClock()
    ws = WSClient(
        url="wss://kalshi.example/ws",
        headers={"Authorization": "REDACTED"},
        subscribe_msg=lambda: {"op": "subscribe"},
        resume_fn=lambda cursor: {"op": "resume", "cursor": cursor},
        transport=transport,
        clock=clock,
        sleeper=clock.sleep,
        ping_interval_s=1000,
        pong_timeout_s=1000,
        session_idle_timeout_s=1000,
        backoff={"base_s": 0, "max_s": 0, "jitter": False, "factor": 1},
    )
    return ws, transport


def make_connector(
    *,
    sessions: List[Dict[str, Any]],
    symbols: List[str],
    frame_map: Mapping[str, str],
    ts_scale: str = "ns",
    chunker_rows: int = 3,
    dlq=None,
    metrics=None,
) -> tuple[KalshiWSConnector, MemStorage, Checkpoint, FakeTransport]:
    ws_client, transport = make_ws_client(sessions)
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "KALSHI", "TRADES", schema_ver="v1")
    checkpoint = Checkpoint(MemKV(), "ingest/KALSHI/TRADES/connector")
    chunker = Chunker(chunker_rows, 1_000_000, 3600)

    connector = KalshiWSConnector(
        name="kalshi.trades",
        source="KALSHI",
        dataset="TRADES",
        connector_id="kalshi.trades.ws",
        ws_client=ws_client,
        writer=writer,
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=chunker,
        symbols=symbols,
        frame_map=frame_map,
        ts_scale=ts_scale,
        metrics=metrics,
        dlq=dlq,
    )
    return connector, storage, checkpoint, transport


def run_connector(connector: KalshiWSConnector, until, timeout: float = 1.0) -> None:
    thread = threading.Thread(target=connector.run_forever, daemon=True)
    thread.start()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if until():
            break
        time.sleep(0.01)
    connector.shutdown()
    thread.join(timeout=1)


FRAME_MAP = {
    "event_time_ns": "t",
    "symbol": "s",
    "venue": "const:KALSHI",
    "price": "p",
    "size": "q",
    "vendor_trade_id": "trade_id",
    "vendor_seq": "vendor_seq",
}


def with_sequence(frame: Mapping[str, Any], seq: int) -> Mapping[str, Any]:
    enriched = dict(frame)
    enriched["sequence"] = seq
    enriched["cursor"] = seq
    enriched["vendor_seq"] = seq
    return enriched


def test_happy_path_flush_and_checkpoint():
    frames = [
        with_sequence({"t": 1715107200123, "s": "YES.NO", "p": "0.42", "q": 5, "trade_id": "abc1"}, 1),
        with_sequence({"t": 1715107200456, "s": "YES.NO", "p": "0.43", "q": 3, "trade_id": "abc2"}, 2),
        with_sequence({"t": 1715107200789, "s": "YES.NO", "p": "0.41", "q": 2, "trade_id": "abc3"}, 3),
    ]
    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=3,
    )

    run_connector(connector, lambda: len(storage.blobs) == 1)

    assert len(storage.blobs) == 1
    final_uri, meta = next(iter(storage.blobs.items()))
    meta = meta[1]
    assert meta["row_count"] == "3"
    state = checkpoint.load()
    assert state["last_final_uri"] == final_uri
    assert state["max_event_time_ns"] == 1715107200789 * 1_000_000


def test_symbol_filter_drops_mismatched_frames():
    metrics = MetricsStub()
    frames = [
        with_sequence({"t": 1, "s": "OTHER", "p": "0.1", "q": 1, "trade_id": "x"}, 1),
        with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 2, "trade_id": "y"}, 2),
    ]
    connector, storage, _, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=1,
        metrics=metrics,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)

    drop_events = [c for c in metrics.counters if c[0] == "frames_dropped_total"]
    assert any(evt[2].get("reason") == "symbol_filter" for evt in drop_events)


def test_missing_vendor_id_goes_to_dlq():
    dlq = DLQStub()
    bad = with_sequence({"t": 1, "s": "YES.NO", "p": "0.1", "q": 1}, 1)
    bad.pop("trade_id", None)
    bad.pop("vendor_seq", None)
    frames = [
        bad,
        with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 2, "trade_id": "ok"}, 2),
    ]
    connector, storage, _, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=1,
        dlq=dlq,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)
    assert len(dlq.records) == 1


def test_timestamp_scaling_seconds():
    frames = [
        with_sequence({"t": 1715107200, "s": "YES.NO", "p": "0.5", "q": 1, "trade_id": "a"}, 1),
    ]
    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="s",
        chunker_rows=1,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)
    state = checkpoint.load()
    assert state["max_event_time_ns"] == 1715107200 * 1_000_000_000


def test_resume_sends_cursor():
    session_one = {"frames": [with_sequence({"t": 1, "s": "YES.NO", "p": "0.1", "q": 1, "trade_id": "a"}, 1), "__CLOSE__"]}
    session_two = {"frames": [with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 1, "trade_id": "b"}, 2)]}
    connector, storage, _, transport = make_connector(
        sessions=[session_one, session_two],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=1,
    )
    run_connector(connector, lambda: len(storage.blobs) >= 2)
    assert any(payload.get("op") == "resume" for payload in transport.sent_payloads)


def test_heartbeat_ignored():
    frames = [
        {"type": "heartbeat"},
        with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 1, "trade_id": "b"}, 1),
    ]
    connector, storage, _, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=1,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)
    assert len(storage.blobs) == 1


def test_bad_types_routed_to_dlq():
    dlq = DLQStub()
    frames = [
        with_sequence({"t": 1, "s": "YES.NO", "p": "abc", "q": 1, "trade_id": "bad"}, 1),
        with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 1, "trade_id": "good"}, 2),
    ]
    connector, storage, _, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=1,
        dlq=dlq,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)
    assert len(dlq.records) >= 1


def test_flush_on_shutdown():
    frames = [
        with_sequence({"t": 1, "s": "YES.NO", "p": "0.1", "q": 1, "trade_id": "a"}, 1),
        with_sequence({"t": 2, "s": "YES.NO", "p": "0.2", "q": 1, "trade_id": "b"}, 2),
    ]
    connector, storage, _, _ = make_connector(
        sessions=[{"frames": frames}],
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
        ts_scale="ms",
        chunker_rows=10,
    )
    run_connector(connector, lambda: len(storage.blobs) == 1)
    assert len(storage.blobs) == 1


def test_auth_failure_stops():
    transport = FakeTransport([{"frames": [], "http_code": 401}])
    clock = ManualClock()
    ws = WSClient(
        url="wss://kalshi.example/ws",
        headers={"Authorization": "bad"},
        subscribe_msg={"op": "subscribe"},
        transport=transport,
        clock=clock,
        sleeper=clock.sleep,
    )
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "KALSHI", "TRADES", schema_ver="v1")
    checkpoint = Checkpoint(MemKV(), "ingest/KALSHI/TRADES/auth")
    chunker = Chunker(1, 1_000_000, 3600)
    connector = KalshiWSConnector(
        name="kalshi.trades",
        source="KALSHI",
        dataset="TRADES",
        connector_id="kalshi.trades.ws",
        ws_client=ws,
        writer=writer,
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=chunker,
        symbols=["YES.NO"],
        frame_map=FRAME_MAP,
    )
    with pytest.raises(WSProtocolError, match="auth"):
        connector.run_forever()
