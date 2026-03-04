from __future__ import annotations

import threading
import time
from typing import Any, Callable, Iterable, Mapping, Optional, Protocol, Tuple

from data.ingest.common.checkpoint import Checkpoint, CheckpointError
from data.ingest.common.chunker import Chunker
from data.ingest.common.uid import build_uid as default_uid_builder
from data.ingest.common.writer import Writer, WriterError


class VendorClient(Protocol):
    def fetch(self) -> Iterable[Any]: ...

    def cursor(self) -> str | int | None: ...

    def stop(self) -> None: ...  # optional


class BaseConnector:
    """
    Vendor-agnostic ingestion controller that orchestrates fetch → parse → dedupe →
    buffering → writer flush → checkpoint. Subclasses implement `parse`.
    """

    def __init__(
        self,
        *,
        name: str,
        source: str,
        dataset: str,
        connector_id: str,
        client: VendorClient,
        writer: Writer,
        checkpoint: Checkpoint,
        uid_builder=default_uid_builder,
        chunker: Chunker,
        deduper=None,
        watermark=None,
        metrics=None,
        rate_limiter=None,
        now_ms_callable=None,
        git_sha: str = "dev",
        flush_backoff_seconds: float = 0.5,
        cursor_extractor: Optional[Callable[[Any], Optional[str | int]]] = None,
    ):
        self._name = name
        self._source = source
        self._dataset = dataset
        self._connector_id = connector_id
        self._client = client
        self._writer = writer
        self._checkpoint = checkpoint
        self._uid_builder = uid_builder
        self._chunker = chunker
        self._deduper = deduper
        self._watermark = watermark
        self._metrics = metrics
        self._rate_limiter = rate_limiter
        self._now_ms = now_ms_callable or (lambda: int(time.time() * 1000))
        self._git_sha = git_sha
        self._flush_backoff = flush_backoff_seconds
        self._cursor_extractor = cursor_extractor
        self._extracted_cursor: Optional[str | int] = None

        self._running = False
        self._stop_requested = False
        self._current_state: Optional[Mapping[str, Any]] = None
        self._pending_flush: Optional[
            Tuple[list[Mapping[str, Any]], dict, str]
        ] = None
        self._lock = threading.Lock()
        self._flush_seq = 0

    def parse(self, raw_msg: Any) -> Optional[Mapping[str, Any]]:
        raise NotImplementedError

    def run_forever(self) -> None:
        with self._lock:
            if self._running:
                return
            self._running = True
            self._stop_requested = False

        self._bootstrap()
        try:
            self._process_loop()
            self._drain_if_needed()
        finally:
            with self._lock:
                self._running = False

    def shutdown(self) -> None:
        self._stop_requested = True
        if hasattr(self._client, "stop"):
            try:
                self._client.stop()  # type: ignore[attr-defined]
            except Exception:
                pass

        with self._lock:
            if self._running:
                return
        self._drain_if_needed()

    # ------------------------------------------------------------------ internal

    def _bootstrap(self) -> None:
        self._current_state = self._checkpoint.load()

    def _process_loop(self) -> None:
        for raw in self._client.fetch():
            if self._stop_requested:
                break
            self._rate_limit_if_needed()
            self._emit_heartbeat()

            # Extract custom cursor if extractor provided
            if self._cursor_extractor and isinstance(raw, dict):
                try:
                    result = self._cursor_extractor(raw)
                    if result is not None:
                        self._extracted_cursor = result
                except Exception:
                    pass  # Cursor extraction is optional, don't fail ingestion

            try:
                parsed = self.parse(raw)
            except Exception as exc:
                self._record_error("parse", exc)
                continue

            if parsed is None:
                continue

            try:
                record = self._annotate_record(parsed)
            except ValueError as exc:
                self._record_error("parse", exc)
                continue

            ingest_time_ms = self._now_ms()
            record["source"] = self._source
            record["dataset"] = self._dataset
            record["ingest_time_ms"] = ingest_time_ms

            builder = self._uid_builder
            try:
                uid_bytes = (
                    builder.build_uid(record)  # type: ignore[attr-defined]
                    if hasattr(builder, "build_uid")
                    else builder(record)
                )
            except Exception as exc:
                self._record_error("uid", exc)
                continue

            uid = uid_bytes.hex()
            record["uid"] = uid

            if self._deduper and self._deduper.seen(uid):
                continue

            self._chunker.append(record)
            if self._watermark:
                try:
                    self._watermark.update(record["event_time_ns"])
                except Exception:
                    pass

            if self._chunker.should_flush():
                self._flush_and_commit()

        self._stop_requested = True

    def _annotate_record(self, record: Mapping[str, Any]) -> dict:
        required = (
            "event_time_ns",
            "symbol",
            "venue",
            "price",
            "size",
        )
        missing = [f for f in required if f not in record]
        if missing:
            raise ValueError(f"parse:missing:{','.join(missing)}")

        if not isinstance(record["event_time_ns"], int) or record["event_time_ns"] <= 0:
            raise ValueError("parse:invalid:event_time_ns")

        if not (record.get("vendor_trade_id") or record.get("vendor_seq")):
            raise ValueError("parse:missing:vendor_id")

        return dict(record)

    def _flush_and_commit(self) -> None:
        if self._pending_flush is None:
            records, meta = self._chunker.drain()
            if not records:
                return
            seq = self._next_part_seq()
            self._pending_flush = (records, meta, seq)

        while self._pending_flush:
            records, meta, seq = self._pending_flush
            start_ms = self._now_ms()
            try:
                final_uri, meta_out = self._writer.flush(
                    records, meta, part_seq=seq
                )
                state = self._build_checkpoint_state(final_uri, meta_out)
                self._checkpoint.save(state)
                self._current_state = state
                self._pending_flush = None
                self._record_flush_metrics(meta_out, start_ms)
            except WriterError as exc:
                self._record_error("writer", exc)
                time.sleep(self._flush_backoff)
            except CheckpointError as exc:
                self._record_error("checkpoint", exc)
                raise

    def _build_checkpoint_state(
        self, final_uri: str, meta_out: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        cursor = self._extracted_cursor or self._client.cursor()
        if cursor is None:
            raise CheckpointError("missing:vendor_cursor")
        schema_version = getattr(self._writer, "schema_ver", None) or "v1"

        return {
            "version": 1,
            "source": self._source,
            "dataset": self._dataset,
            "connector_id": self._connector_id,
            "vendor_cursor": str(cursor),
            "max_event_time_ns": int(meta_out["max_event_time_ns"]),
            "last_final_uri": final_uri,
            "schema_ver": schema_version,
            "git_sha": self._git_sha,
            "saved_at_ms": self._now_ms(),
        }

    def _drain_if_needed(self) -> None:
        if self._pending_flush or not self._chunker.is_empty():
            self._flush_and_commit()

    # ---------------------------------------------------------------- utilities

    def _rate_limit_if_needed(self) -> None:
        if not self._rate_limiter:
            return
        for method in ("acquire", "allow", "sleep"):
            func = getattr(self._rate_limiter, method, None)
            if callable(func):
                func()
                return

    def _record_error(self, err_class: str, exc: Exception) -> None:
        if self._metrics and hasattr(self._metrics, "incr"):
            self._metrics.incr(
                "ingest.errors_total",
                1,
                tags={"class": err_class},
            )

    def _emit_heartbeat(self) -> None:
        if self._metrics and hasattr(self._metrics, "gauge"):
            self._metrics.gauge("ingest.heartbeat_ms", self._now_ms())

    def _record_flush_metrics(self, meta_out: Mapping[str, Any], start_ms: int) -> None:
        if not self._metrics:
            return

        now_ms = self._now_ms()
        flush_seconds = max(0.0, (now_ms - start_ms) / 1000.0)
        lag_ms = max(
            0,
            now_ms - int(int(meta_out["max_event_time_ns"]) / 1_000_000),
        )

        if hasattr(self._metrics, "histogram"):
            self._metrics.histogram(
                "ingest.flush_seconds",
                flush_seconds,
                tags={"dataset": self._dataset},
            )
        if hasattr(self._metrics, "gauge"):
            self._metrics.gauge(
                "ingest.event_lag_ms",
                lag_ms,
                tags={"dataset": self._dataset},
            )
        if hasattr(self._metrics, "incr"):
            self._metrics.incr(
                "ingest.flush_rows",
                int(meta_out.get("row_count_written", 0)),
                tags={"dataset": self._dataset},
            )

    def _next_part_seq(self) -> str:
        self._flush_seq += 1
        return f"{self._flush_seq:06d}"
