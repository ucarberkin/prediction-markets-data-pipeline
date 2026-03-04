from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, Deque, Dict, Iterable, Mapping, Optional, Protocol, Union
from collections import deque


class WSClientError(RuntimeError):
    """Base class for websocket client errors."""


class WSProtocolError(WSClientError):
    """Raised when the server or transport violates the protocol."""


class GapDetected(WSClientError):
    """Raised/yielded when a sequence gap is encountered."""

    def __init__(self, expected: int, got: int, last: int):
        super().__init__(f"gap:{expected}->{got}")
        self.expected = expected
        self.got = got
        self.last = last


class Transport(Protocol):
    def open(self, url: str, headers: Mapping[str, str]) -> None:
        ...

    def send_json(self, payload: Mapping[str, Any]) -> None:
        ...

    def recv(self, timeout_s: float) -> Optional[bytes]:
        """
        Return a frame as raw bytes, or None on timeout. Return b'' to
        indicate the server closed the stream.
        """

    def send_ping(self) -> None:
        ...

    def recv_pong(self, timeout_s: float) -> bool:
        ...

    def close(self) -> None:
        ...

    def status(self) -> Mapping[str, Any]:
        ...


@dataclass
class _HeartBeat:
    size: int


class _Disconnect(Exception):
    def __init__(self, reason: str):
        self.reason = reason


class _FrameError(Exception):
    def __init__(self, reason: str):
        self.reason = reason


class WSClient:
    def __init__(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        subscribe_msg: Mapping[str, Any] | Callable[[], Mapping[str, Any]],
        resume_fn: Optional[Callable[[Union[str, int, None]], Mapping[str, Any]]] = None,
        transport: Transport,
        ping_interval_s: int = 20,
        pong_timeout_s: int = 10,
        session_idle_timeout_s: int = 60,
        close_grace_s: int = 5,
        max_inflight_kb: int = 512,
        frame_max_bytes: int = 1_000_000,
        backoff: Optional[Mapping[str, Any]] = None,
        max_connect_failures: int = 8,
        idle_retries_max: int = 3,
        on_event: Optional[Callable[[str, Mapping[str, Any]], None]] = None,
        clock: Optional[Callable[[], float]] = None,
        sleeper: Optional[Callable[[float], None]] = None,
        json_loader: Optional[Callable[[bytes], Mapping[str, Any]]] = None,
    ):
        self._url = url
        self._headers = dict(headers)
        self._subscribe_msg = subscribe_msg
        self._resume_fn = resume_fn
        self._transport = transport
        self._ping_interval = float(ping_interval_s)
        self._pong_timeout = float(pong_timeout_s)
        self._session_idle_timeout = float(session_idle_timeout_s)
        self._close_grace = float(close_grace_s)
        self._max_inflight_bytes = max_inflight_kb * 1024
        self._frame_max_bytes = frame_max_bytes
        self._backoff_config = {
            "base_s": 1.0,
            "max_s": 30.0,
            "jitter": True,
            "factor": 2.0,
        }
        if backoff:
            self._backoff_config.update(backoff)
        self._max_connect_failures = max_connect_failures
        self._idle_retries_max = idle_retries_max
        self._on_event = on_event
        self._clock = clock or time.monotonic
        self._sleeper = sleeper or time.sleep
        self._json_loader = json_loader or json.loads

        self._connected = False
        self._closed = False
        self._close_deadline: Optional[float] = None

        self._cursor: Union[str, int, None] = None
        self._last_sequence: Optional[int] = None
        self._last_activity = self._clock()
        self._last_ping = self._last_activity
        self._last_pong = self._last_activity

        self._heartbeat_buffer: Deque[_HeartBeat] = deque()
        self._heartbeat_bytes = 0

        self._backoff_attempt = 0
        self._connect_failures = 0
        self._idle_retries = 0
        self._resume_failures = 0

    # ------------------------------------------------------------------ public

    def connect(self) -> None:
        self._connect_once(initial=True)

    def read(self) -> Iterable[Mapping[str, Any] | GapDetected]:
        if not self._connected and not self._closed:
            self.connect()

        while True:
            if self._closed:
                if self._close_deadline is None:
                    self._close_deadline = self._clock() + self._close_grace
                    if self._connected:
                        self._transport.close()
                        self._connected = False
                if self._clock() >= self._close_deadline:
                    return
            try:
                yield from self._session_loop()
                # normal end (server close) triggers reconnect
                if self._closed:
                    return
                self._handle_disconnect("server_close")
                self._attempt_reconnect_with_budget()
            except _Disconnect as exc:
                if exc.reason == "idle":
                    self._idle_retries += 1
                    if self._idle_retries > self._idle_retries_max:
                        raise WSProtocolError("idle_budget_exhausted")
                else:
                    self._idle_retries = 0
                self._handle_disconnect(exc.reason)
                if self._closed:
                    return
                self._attempt_reconnect_with_budget()
            except _FrameError as exc:
                self._idle_retries = 0
                self._emit_event("error", {"reason": exc.reason, "detail": exc.reason})
                self._handle_disconnect("error")
                if self._closed:
                    return
                self._attempt_reconnect_with_budget()

    def cursor(self) -> Union[str, int, None]:
        return self._cursor

    def close(self) -> None:
        self._closed = True
        self._close_deadline = self._clock() + self._close_grace
        if self._connected:
            try:
                self._transport.close()
            finally:
                self._connected = False
                self._emit_event("disconnected", {"reason": "shutdown"})

    # ---------------------------------------------------------------- internal

    def _connect_once(self, *, initial: bool) -> None:
        if self._closed:
            return
        try:
            self._transport.open(self._url, self._headers)
        except WSProtocolError:
            self._connect_failures += 1
            raise
        except Exception as exc:
            self._connect_failures += 1
            raise WSProtocolError("handshake") from exc

        status = self._transport.status() or {}
        code = status.get("http_code")
        if code in (401, 403):
            self._connect_failures += 1
            raise WSProtocolError("auth")

        self._after_successful_connect()

    def _after_successful_connect(self) -> None:
        self._connected = True
        self._backoff_attempt = 0
        self._connect_failures = 0
        now = self._clock()
        self._last_activity = now
        self._last_ping = now
        self._last_pong = now
        payload, resume = self._build_start_payload()
        self._transport.send_json(payload)
        self._emit_event("connected", {"resume": resume, "cursor": self._cursor})

    def _build_start_payload(self) -> tuple[Mapping[str, Any], bool]:
        if self._cursor is not None and self._resume_fn and self._resume_failures < 3:
            self._resume_failures += 1
            return self._resume_fn(self._cursor), True

        # Fall back to fresh subscribe after 3 resume failures or no cursor
        if self._resume_failures >= 3:
            self._emit_event("resume_fallback", {"cursor": self._cursor, "failures": self._resume_failures})
            self._cursor = None
            self._resume_failures = 0

        payload = self._subscribe_msg() if callable(self._subscribe_msg) else self._subscribe_msg
        return payload, False

    def _session_loop(self) -> Iterable[Mapping[str, Any] | GapDetected]:
        while not self._closed:
            now = self._clock()
            if self._transport.recv_pong(0.0):
                self._last_pong = now
                self._last_activity = now

            if now - self._last_ping >= self._ping_interval:
                self._transport.send_ping()
                self._last_ping = now

            if now - self._last_pong > self._pong_timeout:
                raise _Disconnect("pong_timeout")

            if now - self._last_activity > self._session_idle_timeout:
                raise _Disconnect("idle")

            frame = self._transport.recv(timeout_s=0.1)
            if frame is None:
                continue
            if frame == b"":
                raise _Disconnect("server_close")
            if len(frame) > self._frame_max_bytes:
                raise _FrameError("frame_too_large")

            now = self._clock()
            self._last_activity = now

            try:
                message = self._json_loader(frame)
            except Exception:
                raise _FrameError("bad_json")

            if not isinstance(message, Mapping):
                raise _FrameError("bad_json")

            if self._is_heartbeat(message):
                self._add_heartbeat(len(frame))
                continue

            if len(frame) + self._heartbeat_bytes > self._max_inflight_bytes:
                self._drop_heartbeats()
                if len(frame) > self._max_inflight_bytes:
                    raise _Disconnect("overflow")
            gap = self._update_sequence(message)
            if gap:
                self._idle_retries = 0
                self._emit_event(
                    "gap",
                    {"expected": gap.expected, "got": gap.got, "last": gap.last},
                )
                yield gap
            self._update_cursor(message)
            self._idle_retries = 0
            self._resume_failures = 0
            yield message

    def _is_heartbeat(self, message: Mapping[str, Any]) -> bool:
        msg_type = message.get("type")
        if isinstance(msg_type, str) and msg_type.lower() in {"heartbeat", "ping", "pong"}:
            return True
        return False

    def _add_heartbeat(self, size: int) -> None:
        self._heartbeat_buffer.append(_HeartBeat(size=size))
        self._heartbeat_bytes += size
        if self._heartbeat_bytes > self._max_inflight_bytes:
            self._drop_heartbeats()

    def _update_sequence(self, message: Mapping[str, Any]) -> Optional[GapDetected]:
        seq = message.get("sequence")
        if not isinstance(seq, int):
            return None
        if self._last_sequence is None:
            self._last_sequence = seq
            return None
        if seq == self._last_sequence or seq == self._last_sequence + 1:
            self._last_sequence = seq
            return None
        gap = GapDetected(expected=self._last_sequence + 1, got=seq, last=self._last_sequence)
        self._last_sequence = seq
        return gap

    def _update_cursor(self, message: Mapping[str, Any]) -> None:
        if "cursor" in message:
            self._cursor = message["cursor"]
        elif "token" in message:
            self._cursor = message["token"]
        elif "sequence" in message and isinstance(message["sequence"], int):
            self._cursor = message["sequence"]

    def _emit_event(self, kind: str, payload: Mapping[str, Any]) -> None:
        if self._on_event:
            try:
                self._on_event(kind, dict(payload))
            except Exception:
                pass

    def _drop_heartbeats(self) -> None:
        self._heartbeat_buffer.clear()
        self._heartbeat_bytes = 0

    def _handle_disconnect(self, reason: str) -> None:
        if self._connected:
            try:
                self._transport.close()
            except Exception:
                pass
            self._connected = False
        self._emit_event("disconnected", {"reason": reason})
        self._last_ping = self._clock()
        self._last_pong = self._last_ping
        self._heartbeat_buffer.clear()
        self._heartbeat_bytes = 0

    def _attempt_reconnect_with_budget(self) -> None:
        while not self._closed:
            delay = self._next_backoff_delay()
            if delay > 0:
                self._sleeper(delay)
            try:
                self._transport.open(self._url, self._headers)
                status = self._transport.status() or {}
                code = status.get("http_code")
                if code in (401, 403):
                    raise WSProtocolError("auth")
                self._after_successful_connect()
                return
            except WSProtocolError as exc:
                if exc.args and exc.args[0] == "auth":
                    raise
                self._connect_failures += 1
                if self._connect_failures >= self._max_connect_failures:
                    raise WSProtocolError("connect_budget_exhausted") from exc
            except Exception:
                self._connect_failures += 1
                if self._connect_failures >= self._max_connect_failures:
                    raise WSProtocolError("connect_budget_exhausted")

    def _next_backoff_delay(self) -> float:
        base = float(self._backoff_config.get("base_s", 1.0))
        max_s = float(self._backoff_config.get("max_s", 30.0))
        factor = float(self._backoff_config.get("factor", 2.0))
        jitter = bool(self._backoff_config.get("jitter", True))

        delay = min(max_s, base * (factor ** self._backoff_attempt))
        self._backoff_attempt += 1
        if jitter:
            delay = random.uniform(0.5 * delay, 1.5 * delay)
        return delay
