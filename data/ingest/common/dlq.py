from __future__ import annotations

import datetime as _dt
import gzip
import hashlib
import io
import json
import re
import secrets
import time
from typing import Any, Callable, List, Mapping, Optional, Tuple


_REASON_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_REASONS_CAP = 16
_FIELD_OVERHEAD = 2
_LINE_OVERHEAD = 1
_INT_BYTES = 8
_FLOAT_BYTES = 16


class DLQError(RuntimeError):
    """Raised for configuration or storage failures inside the DLQ."""


def _require_positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise DLQError("config")
    return value


def _sanitize_reason(reason: Any) -> str:
    if isinstance(reason, str) and _REASON_PATTERN.match(reason):
        return reason
    return "other"


def _estimate_record_size(record: Mapping[str, Any]) -> int:
    total = 0
    for key, value in record.items():
        total += _FIELD_OVERHEAD
        total += len(str(key))
        total += _estimate_value_size(value)
    return total + _LINE_OVERHEAD


def _estimate_value_size(value: Any) -> int:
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
    return len(str(value))


def _serialize_records(records: List[Mapping[str, Any]]) -> Tuple[bytes, str]:
    buffer = io.BytesIO()
    sha256 = hashlib.sha256()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as gz:
        for record in records:
            line = json.dumps(
                record, ensure_ascii=False, separators=(",", ":"), sort_keys=True
            )
            raw = (line + "\n").encode("utf-8")
            sha256.update(raw)
            gz.write(raw)
    return buffer.getvalue(), sha256.hexdigest()


class DLQ:
    """
    Lightweight buffer that quarantines malformed vendor payloads without blocking
    ingestion. Records are serialized to JSONL.gz under raw/_dlq/{dataset}.
    """

    def __init__(
        self,
        storage: Any,
        lake_uri: str,
        dataset: str,
        max_rows: int = 50_000,
        max_bytes: int = 64 * 1024 * 1024,
        max_seconds: int = 60,
        clock: Optional[Callable[[], float]] = None,
        connector_id: Optional[str] = None,
        source: Optional[str] = None,
    ):
        if not isinstance(lake_uri, str) or not lake_uri.strip():
            raise DLQError("config")
        if not isinstance(dataset, str) or not dataset.strip():
            raise DLQError("config")
        for method in ("put_bytes", "copy", "delete"):
            if not hasattr(storage, method):
                raise DLQError("config")

        self._storage = storage
        self._lake_uri = lake_uri.rstrip("/")
        self._dataset = dataset
        self._max_rows = _require_positive_int("max_rows", max_rows)
        self._max_bytes = _require_positive_int("max_bytes", max_bytes)
        self._max_seconds = _require_positive_int("max_seconds", max_seconds)
        self._clock = clock or time.time
        self._connector_id = connector_id
        self._source = source

        self._seq = 0
        self._buffer: List[Mapping[str, Any]] = []
        self._row_count = 0
        self._byte_count = 0
        self._opened_at_s: Optional[float] = None
        self._reason_counts: dict[str, int] = {}
        self._reasons_seen: set[str] = set()
        self._first_reason: Optional[str] = None

    def write(self, record: Mapping[str, Any], reason: str) -> None:
        """Queue one bad record with a reason."""
        sanitized_reason = _sanitize_reason(reason)
        ingest_time_ms = int(self._clock() * 1000)

        enriched = dict(record)
        enriched["dlq_reason"] = sanitized_reason
        enriched["dlq_ingest_time_ms"] = ingest_time_ms
        enriched["dlq_dataset"] = self._dataset
        source_value = self._source or enriched.get("source") or ""
        enriched["dlq_source"] = source_value
        if self._connector_id:
            enriched["dlq_connector_id"] = self._connector_id

        estimated_size = _estimate_record_size(enriched)

        if self._opened_at_s is None:
            self._opened_at_s = float(self._clock())

        self._buffer.append(enriched)
        self._row_count += 1
        self._byte_count += estimated_size
        self._track_reason(sanitized_reason)

        if self._should_flush():
            self._publish_buffer()

    def flush(self) -> Tuple[str, dict]:
        """Force publish the buffer if it is non-empty."""
        if not self._row_count:
            return "", {}
        return self._publish_buffer()

    def stats(self) -> dict:
        """Return current buffer status without flushing."""
        opened = self._opened_at_s
        age = 0.0
        if opened is not None:
            age = max(0.0, float(self._clock()) - opened)
        return {
            "row_count": self._row_count,
            "byte_count": self._byte_count,
            "opened_at_s": opened,
            "age_seconds": age,
            "reasons_set_size": len(self._reasons_seen),
            "first_reason": self._first_reason,
            "dominant_reason": self._dominant_reason(),
        }

    def close(self) -> None:
        """Flush and release resources. Idempotent."""
        self.flush()

    # Internal helpers -------------------------------------------------

    def _track_reason(self, reason: str) -> None:
        self._reason_counts[reason] = self._reason_counts.get(reason, 0) + 1
        if self._first_reason is None:
            self._first_reason = reason
        if reason in self._reasons_seen:
            return
        if len(self._reasons_seen) < _REASONS_CAP:
            self._reasons_seen.add(reason)

    def _should_flush(self) -> bool:
        if not self._row_count:
            return False
        if self._row_count >= self._max_rows:
            return True
        if self._byte_count >= self._max_bytes:
            return True
        if self._opened_at_s is None:
            return False
        current_age = self._clock() - self._opened_at_s
        return current_age >= self._max_seconds

    def _dominant_reason(self) -> str:
        if not self._reason_counts:
            return "other"
        ordered = sorted(
            self._reason_counts.items(), key=lambda item: (-item[1], item[0])
        )
        return ordered[0][0]

    def _publish_buffer(self) -> Tuple[str, dict]:
        records = list(self._buffer)
        row_count = self._row_count
        byte_count = self._byte_count
        opened_at = self._opened_at_s
        if opened_at is None:
            opened_at = float(self._clock())
        closed_at = float(self._clock())
        dominant_reason = self._dominant_reason()
        seq = self._next_seq()
        first_reason = self._first_reason or dominant_reason
        reasons_set_size = len(self._reasons_seen)

        payload_bytes, payload_sha256 = _serialize_records(records)
        dt = _dt.datetime.fromtimestamp(closed_at, tz=_dt.timezone.utc)
        dt_str = dt.strftime("%Y-%m-%d")
        hour_str = dt.strftime("%H")
        wall_ms = int(closed_at * 1000)

        base_path = f"{self._lake_uri}/raw/_dlq/{self._dataset}"
        reason_path = f"reason={dominant_reason}"
        final_uri = (
            f"{base_path}/dt={dt_str}/hour={hour_str}/{reason_path}/"
            f"part-{wall_ms}-{seq}.json.gz"
        )
        rand_suffix = secrets.token_hex(4)
        temp_uri = (
            f"{base_path}/dt={dt_str}/hour={hour_str}/{reason_path}/_tmp/"
            f"part-{wall_ms}-{seq}-{rand_suffix}.json.gz"
        )

        headers = {
            "row_count": str(row_count),
            "payload_sha256": payload_sha256,
            "opened_at_s": f"{opened_at:.6f}",
            "closed_at_s": f"{closed_at:.6f}",
            "first_reason": first_reason,
            "reasons_set_size": str(reasons_set_size),
        }

        temp_written = False
        try:
            self._storage.put_bytes(temp_uri, payload_bytes, metadata=headers)
            temp_written = True
            self._storage.copy(temp_uri, final_uri, metadata=headers)
            self._storage.delete(temp_uri)
        except Exception as exc:
            if temp_written:
                try:
                    self._storage.delete(temp_uri)
                except Exception:
                    pass
            self._reset_buffer()
            raise DLQError(f"storage:{exc}") from exc

        meta_out = {
            "row_count": row_count,
            "payload_sha256": payload_sha256,
            "payload_bytes": len(payload_bytes),
            "opened_at_s": opened_at,
            "closed_at_s": closed_at,
            "first_reason": first_reason,
            "reasons_set_size": reasons_set_size,
            "part_seq": seq,
            "dominant_reason": dominant_reason,
            "byte_count": byte_count,
        }
        self._reset_buffer()
        return final_uri, meta_out

    def _next_seq(self) -> str:
        self._seq += 1
        return f"{self._seq:06d}"

    def _reset_buffer(self) -> None:
        self._buffer = []
        self._row_count = 0
        self._byte_count = 0
        self._opened_at_s = None
        self._reason_counts = {}
        self._reasons_seen = set()
        self._first_reason = None
