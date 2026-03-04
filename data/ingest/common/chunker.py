from __future__ import annotations

import time
from decimal import Decimal
from typing import Any, Callable, List, Mapping, Optional, Tuple


class ChunkerError(ValueError):
    """Raised for invalid chunker configuration or record payloads."""


def _require_positive(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ChunkerError("invalid:limits")
    return value


class Chunker:
    """
    Bounded in-memory buffer that tracks rows, bytes, and wall-clock age to decide when
    to flush. Records are stored in FIFO order and metadata snapshots are exposed to
    writers/metrics regardless of whether a flush is triggered.
    """

    def __init__(
        self,
        max_rows: int,
        max_bytes: int,
        max_seconds: int,
        clock: Optional[Callable[[], float]] = None,
    ):
        self._max_rows = _require_positive("max_rows", max_rows)
        self._max_bytes = _require_positive("max_bytes", max_bytes)
        self._max_seconds = _require_positive("max_seconds", max_seconds)
        self._clock = clock or time.time

        self._records: List[Mapping[str, Any]] = []
        self._row_count = 0
        self._byte_count = 0
        self._min_event_time_ns = float("inf")
        self._max_event_time_ns = float("-inf")
        self._opened_at_s: Optional[float] = None
        self._closed_at_s: Optional[float] = None

    def append(self, rec: Mapping[str, Any]) -> dict:
        """Add a record, updating counters and min/max event_time_ns."""
        event_time_ns = rec.get("event_time_ns")
        if not isinstance(event_time_ns, int) or isinstance(event_time_ns, bool):
            raise ChunkerError("invalid:event_time_ns")

        if self._opened_at_s is None:
            self._opened_at_s = float(self._clock())
        self._closed_at_s = None

        estimated_bytes = _estimate_bytes(rec)

        self._records.append(rec)
        self._row_count += 1
        self._byte_count += estimated_bytes
        if event_time_ns < self._min_event_time_ns:
            self._min_event_time_ns = event_time_ns
        if event_time_ns > self._max_event_time_ns:
            self._max_event_time_ns = event_time_ns

        return self.stats()

    def should_flush(self) -> bool:
        """Return True when any flush trigger (rows/bytes/time) is satisfied."""
        if not self._records:
            return False
        if self._row_count >= self._max_rows:
            return True
        if self._byte_count >= self._max_bytes:
            return True
        if self._opened_at_s is None:
            return False
        current_age = self._clock() - self._opened_at_s
        return current_age >= self._max_seconds

    def age_seconds(self) -> int:
        """Wall time since first append in the current buffer, rounded down."""
        if self._opened_at_s is None:
            return 0
        return max(0, int(self._clock() - self._opened_at_s))

    def drain(self) -> Tuple[List[Mapping[str, Any]], dict]:
        """
        Return buffered records and metadata, then reset state. Metadata includes:
        row/byte counts, min/max event_time_ns, and open/close timestamps.
        """
        records = list(self._records)
        closed_at_s = float(self._clock()) if self._row_count else None

        metadata = {
            "row_count": self._row_count,
            "byte_count": self._byte_count,
            "min_event_time_ns": None
            if not self._row_count
            else int(self._min_event_time_ns),
            "max_event_time_ns": None
            if not self._row_count
            else int(self._max_event_time_ns),
            "opened_at_s": self._opened_at_s,
            "closed_at_s": closed_at_s,
        }

        self._reset()
        return records, metadata

    def is_empty(self) -> bool:
        return self._row_count == 0

    def stats(self) -> dict:
        """Return a snapshot of current metadata without mutating state."""
        return {
            "row_count": self._row_count,
            "byte_count": self._byte_count,
            "min_event_time_ns": None
            if not self._row_count
            else int(self._min_event_time_ns),
            "max_event_time_ns": None
            if not self._row_count
            else int(self._max_event_time_ns),
            "opened_at_s": self._opened_at_s,
            "closed_at_s": self._closed_at_s,
        }

    def _reset(self) -> None:
        self._records = []
        self._row_count = 0
        self._byte_count = 0
        self._min_event_time_ns = float("inf")
        self._max_event_time_ns = float("-inf")
        self._opened_at_s = None
        self._closed_at_s = None


_FIELD_OVERHEAD = 2
_INT_BYTES = 8
_FLOAT_BYTES = 16
_DECIMAL_BYTES = 24


def _estimate_bytes(rec: Mapping[str, Any]) -> int:
    """
    Fast, deterministic byte estimator that approximates serialized size without
    allocating intermediate buffers. Sum key sizes, value sizes, and a fixed overhead.
    """
    total = 0
    for key, value in rec.items():
        total += _FIELD_OVERHEAD
        total += len(str(key))
        total += _estimate_value_bytes(value)
    return total


def _estimate_value_bytes(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, str):
        return len(value)
    if isinstance(value, bytes):
        return len(value)
    if isinstance(value, bytearray):
        return len(value)
    if isinstance(value, bool):
        return _INT_BYTES
    if isinstance(value, int):
        return _INT_BYTES
    if isinstance(value, float):
        return _FLOAT_BYTES
    if isinstance(value, Decimal):
        return _DECIMAL_BYTES
    return len(str(value))
