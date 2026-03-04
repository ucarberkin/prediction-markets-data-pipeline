from __future__ import annotations

import json
from collections import deque
from pathlib import Path
import sys
from typing import Any, Deque, Dict, List, Mapping, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.ws_client import GapDetected, WSClient, WSProtocolError


class ManualClock:
    def __init__(self, step: float = 0.0):
        self.time = 0.0
        self.step = step

    def __call__(self) -> float:
        self.time += self.step
        return self.time

    def advance(self, delta: float) -> None:
        self.time += delta

    def sleep(self, duration: float) -> None:
        self.time += duration


class FakeTransport:
    def __init__(self, sessions: List[Dict[str, Any]]):
        self.sessions: Deque[Dict[str, Any]] = deque(sessions)
        self.current: Optional[Dict[str, Any]] = None
        self.sent_payloads: List[Mapping[str, Any]] = []
        self.closed = False

    def open(self, url: str, headers: Mapping[str, str]) -> None:
        if not self.sessions:
            raise RuntimeError("no more sessions")
        session = self.sessions.popleft()
        error = session.get("open_error")
        if error:
            if isinstance(error, Exception):
                raise error
            raise WSProtocolError(str(error))
        self.current = {
            "frames": deque(session.get("frames", [])),
            "pongs": deque(session.get("pongs", [])),
            "http_code": session.get("http_code"),
        }
        self.closed = False

    def send_json(self, payload: Mapping[str, Any]) -> None:
        self.sent_payloads.append(payload)

    def recv(self, timeout_s: float) -> Optional[bytes]:
        if not self.current or not self.current["frames"]:
            return None
        frame = self.current["frames"].popleft()
        if frame == b"__CLOSE__":
            return b""
        return frame

    def send_ping(self) -> None:
        pass

    def recv_pong(self, timeout_s: float) -> bool:
        if not self.current:
            return False
        pongs: Deque[bool] = self.current["pongs"]
        if pongs:
            return pongs.popleft()
        return False

    def close(self) -> None:
        self.closed = True

    def status(self) -> Mapping[str, Any]:
        if not self.current:
            return {}
        return {"http_code": self.current.get("http_code")}


def encode_frame(seq: int, extra: Optional[Dict[str, Any]] = None) -> bytes:
    data = {"sequence": seq, "cursor": seq}
    if extra:
        data.update(extra)
    return json.dumps(data).encode("utf-8")


def make_client(
    transport: FakeTransport,
    *,
    clock: Optional[ManualClock] = None,
    **kwargs: Any,
) -> WSClient:
    clk = clock or ManualClock(step=0.1)
    return WSClient(
        url="wss://kalshi.example",
        headers={"Authorization": "Bearer REDACTED"},
        subscribe_msg={"op": "sub"},
        resume_fn=kwargs.pop("resume_fn", None),
        transport=transport,
        clock=clk,
        sleeper=clk.sleep,
        on_event=kwargs.pop("on_event", None),
        ping_interval_s=kwargs.pop("ping_interval_s", 20),
        pong_timeout_s=kwargs.pop("pong_timeout_s", 10),
        session_idle_timeout_s=kwargs.pop("session_idle_timeout_s", 60),
        close_grace_s=kwargs.pop("close_grace_s", 5),
        max_inflight_kb=kwargs.pop("max_inflight_kb", 512),
        frame_max_bytes=kwargs.pop("frame_max_bytes", 1_000_000),
        backoff=kwargs.pop("backoff", None),
        max_connect_failures=kwargs.pop("max_connect_failures", 8),
        idle_retries_max=kwargs.pop("idle_retries_max", 3),
    )


def test_connect_and_subscribe_ok():
    transport = FakeTransport(
        [
            {"frames": [encode_frame(i) for i in range(1, 4)]},
        ]
    )
    events: List[tuple[str, Mapping[str, Any]]] = []
    client = make_client(transport, on_event=lambda k, p: events.append((k, p)))
    client.connect()
    reader = client.read()
    out = [next(reader), next(reader), next(reader)]
    assert [msg["sequence"] for msg in out] == [1, 2, 3]
    assert client.cursor() == 3
    assert len([e for e in events if e[0] == "connected"]) == 1


def test_pong_timeout_triggers_reconnect():
    transport = FakeTransport(
        [
            {"frames": [encode_frame(1)], "pongs": []},
            {"frames": [encode_frame(2), encode_frame(3)], "pongs": [True]},
        ]
    )
    events: List[tuple[str, Mapping[str, Any]]] = []
    clock = ManualClock(step=1.0)

    def resume_fn(cursor):
        return {"op": "resume", "cursor": cursor}

    client = make_client(
        transport,
        clock=clock,
        on_event=lambda k, p: events.append((k, p)),
        resume_fn=resume_fn,
        ping_interval_s=1,
        pong_timeout_s=2,
        backoff={"base_s": 0.5, "max_s": 0.5, "jitter": False},
    )
    client.connect()
    reader = client.read()
    first = next(reader)
    assert first["sequence"] == 1
    second = next(reader)
    assert second["sequence"] == 2
    assert any(evt[0] == "disconnected" and evt[1]["reason"] == "pong_timeout" for evt in events)
    assert any(evt[0] == "connected" and evt[1]["resume"] for evt in events)


def test_idle_timeout_budget_exhaustion():
    transport = FakeTransport([{"frames": []} for _ in range(3)])
    clock = ManualClock(step=1.0)
    client = make_client(
        transport,
        clock=clock,
        session_idle_timeout_s=1,
        idle_retries_max=2,
        ping_interval_s=5,
    )
    with pytest.raises(WSProtocolError, match="idle_budget_exhausted"):
        list(client.read())


def test_auth_failure_stops_immediately():
    transport = FakeTransport([{"frames": [], "http_code": 401}])
    client = make_client(transport)
    with pytest.raises(WSProtocolError, match="auth"):
        client.connect()


def test_connect_budget_exhaustion():
    transport = FakeTransport(
        [
            {"open_error": RuntimeError("boom")},
            {"open_error": RuntimeError("boom")},
            {"open_error": RuntimeError("boom")},
        ]
    )
    client = make_client(
        transport,
        max_connect_failures=3,
        backoff={"base_s": 0.1, "max_s": 0.1, "jitter": False},
    )
    with pytest.raises(WSProtocolError, match="handshake"):
        client.connect()


def test_backoff_determinism():
    transport = FakeTransport(
        [
            {"open_error": RuntimeError("fail")},
            {"open_error": RuntimeError("fail")},
            {"open_error": RuntimeError("fail")},
            {"open_error": RuntimeError("fail")},
        ]
    )
    clock = ManualClock(step=0.0)
    sleeps: List[float] = []
    client = make_client(
        transport,
        clock=clock,
        backoff={"base_s": 1, "max_s": 8, "jitter": False, "factor": 2},
        max_connect_failures=4,
    )
    client._sleeper = lambda d: sleeps.append(d)
    client._connected = False
    with pytest.raises(WSProtocolError, match="connect_budget_exhausted"):
        client._attempt_reconnect_with_budget()
    assert sleeps[:4] == [1, 2, 4, 8]


def test_queue_overflow_triggers_reconnect():
    large_frame = json.dumps({"sequence": 1, "cursor": 1, "data": "x" * 5000}).encode("utf-8")
    transport = FakeTransport(
        [
            {"frames": [large_frame], "pongs": []},
            {"frames": [encode_frame(2)], "pongs": []},
        ]
    )
    events: List[tuple[str, Mapping[str, Any]]] = []
    client = make_client(
        transport,
        max_inflight_kb=1,
        on_event=lambda k, p: events.append((k, p)),
        frame_max_bytes=10_000,
    )
    client.connect()
    reader = client.read()
    msg = next(reader)
    assert msg["sequence"] == 2
    assert any(evt[0] == "disconnected" and evt[1]["reason"] == "overflow" for evt in events)


def test_gap_detection_event():
    transport = FakeTransport(
        [
            {"frames": [encode_frame(5), encode_frame(8)]},
        ]
    )
    gaps: List[Mapping[str, Any]] = []
    client = make_client(
        transport,
        on_event=lambda k, p: gaps.append(p) if k == "gap" else None,
    )
    client.connect()
    reader = client.read()
    first = next(reader)
    assert first["sequence"] == 5
    gap = next(reader)
    assert isinstance(gap, GapDetected)
    assert gap.expected == 6 and gap.got == 8
    assert gaps[0]["expected"] == 6


def test_oversized_frame_reconnects():
    huge = json.dumps({"sequence": 1, "cursor": 1, "blob": "x" * 2000}).encode("utf-8")
    transport = FakeTransport(
        [
            {"frames": [huge]},
            {"frames": [encode_frame(2)]},
        ]
    )
    events: List[tuple[str, Mapping[str, Any]]] = []
    client = make_client(
        transport,
        frame_max_bytes=100,
        on_event=lambda k, p: events.append((k, p)),
    )
    client.connect()
    reader = client.read()
    msg = next(reader)
    assert msg["sequence"] == 2
    assert any(evt[0] == "error" and evt[1]["reason"] == "frame_too_large" for evt in events)


def test_malformed_json_then_ok():
    transport = FakeTransport(
        [
            {"frames": [b"{not-json}"]},
            {"frames": [encode_frame(1), encode_frame(2)]},
        ]
    )
    events: List[tuple[str, Mapping[str, Any]]] = []
    client = make_client(
        transport,
        on_event=lambda k, p: events.append((k, p)),
    )
    client.connect()
    reader = client.read()
    msgs = [next(reader), next(reader)]
    assert [m["sequence"] for m in msgs] == [1, 2]
    assert any(evt[0] == "error" and evt[1]["reason"] == "bad_json" for evt in events)


def test_close_semantics():
    transport = FakeTransport(
        [
            {"frames": [encode_frame(1), encode_frame(2)]},
        ]
    )
    clock = ManualClock(step=0.1)
    client = make_client(transport, clock=clock, close_grace_s=0.5)
    client.connect()
    reader = client.read()
    first = next(reader)
    assert first["sequence"] == 1
    client.close()
    with pytest.raises(StopIteration):
        next(reader)


def test_resume_path():
    transport = FakeTransport(
        [
            {"frames": [encode_frame(i) for i in range(1, 11)] + [b"__CLOSE__"]},
            {"frames": [encode_frame(11)]},
        ]
    )
    resume_payloads: List[Mapping[str, Any]] = []

    def resume_fn(cursor):
        resume_payloads.append({"cursor": cursor})
        return {"op": "resume", "cursor": cursor}

    client = make_client(transport, resume_fn=resume_fn, backoff={"base_s": 0, "max_s": 0, "jitter": False})
    client.connect()
    reader = client.read()
    for _ in range(11):
        msg = next(reader)
        assert isinstance(msg, Mapping)
    assert resume_payloads[-1]["cursor"] == 10
