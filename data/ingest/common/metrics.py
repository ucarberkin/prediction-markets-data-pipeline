from __future__ import annotations

import re
from typing import Dict, Iterable, Optional, Tuple


class MetricsError(RuntimeError):
    """Raised when metric names or labels are invalid."""


LabelKey = Tuple[str, str, str]


_COUNTERS = {
    "ingest_rows_total",
    "ingest_bytes_total",
    "ingest_errors_total",
    "ingest_ws_reconnects_total",
    "ingest_dlq_rows_total",
    "ingest_flush_total",
    "ingest_flush_rows",
}

_GAUGES = {
    "ingest_event_lag_ms",
    "ingest_checkpoint_age_seconds",
    "ingest_watermark_ms",
    "ingest_spill_bytes",
    "ingest_backfill_gap_seconds",
    "ingest_heartbeat",
}

_HISTOGRAMS = {
    "ingest_flush_seconds",
    "ingest_frame_size_bytes",
}

_LABEL_PATTERN = re.compile(r"^[A-Z0-9_.-]{0,32}$")
_REASON_PATTERN = re.compile(r"^[a-z0-9_.-]{1,32}$")


class Metrics:
    def __init__(
        self,
        default_labels: LabelKey = ("", "", ""),
        buckets_flush_seconds: Iterable[float] = (
            0.1,
            0.25,
            0.5,
            1,
            2,
            5,
            10,
        ),
        buckets_event_lag_ms: Iterable[float] = (100, 250, 500, 1000, 2000, 5000),
        buckets_frame_size_bytes: Iterable[float] = (
            256,
            1024,
            4096,
            16384,
            65536,
        ),
        enable: bool = True,
    ):
        self._enabled = enable
        self._default_labels = self._validate_labels(default_labels)
        self._histogram_bounds = {
            "ingest_flush_seconds": sorted(buckets_flush_seconds),
            "ingest_frame_size_bytes": sorted(buckets_frame_size_bytes),
        }
        self._counters: Dict[str, Dict[LabelKey, Dict[str, Dict]]] = {}
        self._gauges: Dict[str, Dict[LabelKey, Dict[str, float]]] = {}
        self._histograms: Dict[str, Dict[LabelKey, Dict]] = {}

    # Compatibility helpers ----------------------------------------------------

    def _normalize_metric_name(self, name: str) -> str:
        """Normalize metric names: dots→underscores, handle suffix mismatches."""
        # Convert dots to underscores
        normalized = name.replace(".", "_")

        # Handle base_connector calling "ingest.heartbeat_ms" but we have "ingest_heartbeat"
        if normalized == "ingest_heartbeat_ms":
            normalized = "ingest_heartbeat"

        return normalized

    def _tags_to_labels(self, tags: Optional[dict]) -> LabelKey:
        """Convert tags dict to labels tuple for compatibility with external libs."""
        if not tags:
            return self._default_labels

        # Extract known tag keys and convert to uppercase tuple
        # Common patterns: {"class": "parse"}, {"dataset": "trades"}
        class_val = tags.get("class", "")
        dataset_val = tags.get("dataset", "")
        connector_val = tags.get("connector", "")

        # Use first non-empty value, or combine them
        first = (class_val or dataset_val or connector_val or "").upper()
        second = (dataset_val if class_val else "").upper()
        third = (connector_val if (class_val or dataset_val) else "").upper()

        return (first, second, third)

    # Counters -----------------------------------------------------------------

    def inc(
        self,
        name: str,
        labels: Optional[LabelKey] = None,
        value: float = 1.0,
        reason: Optional[str] = None,
        tags: Optional[dict] = None,
    ) -> None:
        if not self._enabled:
            return

        # Normalize metric name (dots → underscores)
        normalized_name = self._normalize_metric_name(name)

        if normalized_name not in _COUNTERS:
            raise MetricsError(f"unknown_metric:{normalized_name}")
        if value < 0:
            raise MetricsError("invalid_counter_value")

        # tags takes precedence over labels
        if tags is not None:
            key = self._validate_labels(self._tags_to_labels(tags))
        else:
            key = self._validate_labels(labels or self._default_labels)

        bucket = self._counters.setdefault(normalized_name, {})
        entry = bucket.setdefault(key, {"value": 0.0, "reasons": {}})
        entry["value"] += value
        if reason:
            reason_key = self._sanitize_reason(reason)
            entry["reasons"][reason_key] = entry["reasons"].get(reason_key, 0.0) + value

    # Gauges -------------------------------------------------------------------

    def set(
        self,
        name: str,
        value: float,
        labels: Optional[LabelKey] = None,
        tags: Optional[dict] = None,
    ) -> None:
        if not self._enabled:
            return

        # Normalize metric name
        normalized_name = self._normalize_metric_name(name)

        if normalized_name not in _GAUGES:
            raise MetricsError(f"unknown_metric:{normalized_name}")

        # tags takes precedence over labels
        if tags is not None:
            key = self._validate_labels(self._tags_to_labels(tags))
        else:
            key = self._validate_labels(labels or self._default_labels)

        bucket = self._gauges.setdefault(normalized_name, {})
        bucket[key] = {"value": float(value)}

    # Histograms ---------------------------------------------------------------

    def observe(
        self,
        name: str,
        value: float,
        labels: Optional[LabelKey] = None,
        tags: Optional[dict] = None,
    ) -> None:
        if not self._enabled:
            return

        # Normalize metric name
        normalized_name = self._normalize_metric_name(name)

        if normalized_name not in _HISTOGRAMS:
            raise MetricsError(f"unknown_metric:{normalized_name}")

        # tags takes precedence over labels
        if tags is not None:
            key = self._validate_labels(self._tags_to_labels(tags))
        else:
            key = self._validate_labels(labels or self._default_labels)

        bucket = self._histograms.setdefault(normalized_name, {})
        entry = bucket.setdefault(key, self._new_histogram(normalized_name))
        entry["count"] += 1
        entry["sum"] += value

        bounds = self._histogram_bounds[normalized_name]
        for bound in bounds:
            if value <= bound:
                entry["buckets"][bound] += 1
        entry["buckets"]["+Inf"] += 1

    # Compatibility aliases for external metrics libraries --------------------

    def incr(
        self,
        name: str,
        value: float = 1.0,
        labels: Optional[LabelKey] = None,
        tags: Optional[dict] = None,
        reason: Optional[str] = None,
    ) -> None:
        """Alias for inc() matching external metrics library conventions."""
        self.inc(name, labels=labels, value=value, reason=reason, tags=tags)

    def gauge(
        self,
        name: str,
        value: float,
        labels: Optional[LabelKey] = None,
        tags: Optional[dict] = None,
    ) -> None:
        """Alias for set() matching external metrics library conventions."""
        self.set(name, value, labels=labels, tags=tags)

    def histogram(
        self,
        name: str,
        value: float,
        labels: Optional[LabelKey] = None,
        tags: Optional[dict] = None,
    ) -> None:
        """Alias for observe() matching external metrics library conventions."""
        self.observe(name, value, labels=labels, tags=tags)

    # Snapshot -----------------------------------------------------------------

    def snapshot(self) -> Dict[str, Dict]:
        if not self._enabled:
            return {}

        def clone(store: Dict[str, Dict[LabelKey, Dict]]) -> Dict[str, Dict]:
            cloned: Dict[str, Dict] = {}
            for metric, series in store.items():
                metric_data: Dict[LabelKey, Dict] = {}
                for key, entry in series.items():
                    metric_data[key] = {
                        field: (value.copy() if isinstance(value, dict) else value)
                        for field, value in entry.items()
                    }
                cloned[metric] = metric_data
            return cloned

        out: Dict[str, Dict] = {}
        out.update(clone(self._counters))
        out.update(clone(self._gauges))
        out.update(clone(self._histograms))
        return out

    # ---------------------------------------------------------------- helpers

    def _validate_labels(self, labels: LabelKey) -> LabelKey:
        if len(labels) != 3:
            raise MetricsError("invalid_label")
        normalized = []
        for part in labels:
            if not _LABEL_PATTERN.match(part):
                raise MetricsError("invalid_label")
            normalized.append(part)
        return tuple(normalized)  # type: ignore[return-value]

    def _sanitize_reason(self, reason: str) -> str:
        candidate = (reason or "").lower()
        if len(candidate) > 32:
            candidate = candidate[:32]
        return candidate if _REASON_PATTERN.match(candidate) else "other"

    def _new_histogram(self, name: str) -> Dict:
        buckets = {bound: 0 for bound in self._histogram_bounds[name]}
        buckets["+Inf"] = 0
        return {"buckets": buckets, "count": 0, "sum": 0.0}
