from __future__ import annotations

import math
from typing import Dict, Optional


class WatermarkError(RuntimeError):
    """Raised for invalid configuration or event-time inputs."""


def _require_positive_float(value: float, name: str) -> float:
    if value is None or value <= 0:
        raise WatermarkError("invalid_config")
    return float(value)


def _require_positive_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise WatermarkError("invalid_config")
    return value


class Watermark:
    """
    Maintains a monotone event-time watermark using an EWMA core with configurable
    smoothing, a late threshold, and optional outlier guards for stale/future data.
    """

    def __init__(
        self,
        *,
        half_life_s: float = 10.0,
        min_samples: int = 3,
        late_threshold_ms: int = 5_000,
        outlier_max_delay_s: Optional[float] = 3600.0,
        outlier_max_future_s: Optional[float] = 5.0,
    ):
        self._half_life_s = _require_positive_float(half_life_s, "half_life_s")
        self._min_samples = _require_positive_int(min_samples, "min_samples")
        self._late_threshold_ns = _require_positive_int(
            late_threshold_ms, "late_threshold_ms"
        ) * 1_000_000

        self._delay_guard_ns = (
            None
            if outlier_max_delay_s is None
            else _require_positive_float(outlier_max_delay_s, "outlier_max_delay_s")
            * 1_000_000_000
        )
        self._future_guard_ns = (
            None
            if outlier_max_future_s is None
            else _require_positive_float(
                outlier_max_future_s, "outlier_max_future_s"
            )
            * 1_000_000_000
        )

        self._samples = 0
        self._last_event_ns: Optional[int] = None
        self._ewma_ns: Optional[float] = None
        self._watermark_ns = 0

    def update(self, event_time_ns: int) -> None:
        """Feed a new event-time sample, updating EWMA and the monotone watermark."""
        event_ns = self._coerce_event(event_time_ns)

        if self._delay_guard_ns and self._watermark_ns > 0:
            if event_ns < self._watermark_ns - self._delay_guard_ns:
                return  # ignore too-old sample

        if self._last_event_ns is not None and self._future_guard_ns:
            max_allowed = self._last_event_ns + int(self._future_guard_ns)
            if event_ns > max_allowed:
                event_ns = max_allowed

        if event_ns < 0:
            raise WatermarkError("invalid_event_time")

        if self._last_event_ns is None:
            delta_seconds = 0.0
        else:
            delta_seconds = max(0.0, (event_ns - self._last_event_ns) / 1_000_000_000)

        if self._ewma_ns is None:
            ewma = float(event_ns)
        else:
            if delta_seconds == 0.0:
                alpha = 0.0
            else:
                alpha = 1.0 - math.pow(
                    0.5, delta_seconds / self._half_life_s
                )
            ewma = self._ewma_ns + alpha * (event_ns - self._ewma_ns)
            ewma = max(float(event_ns), ewma)

        self._ewma_ns = ewma
        self._samples += 1
        self._last_event_ns = event_ns

        if self._samples < self._min_samples:
            return

        candidate = int(min(self._ewma_ns, float(self._last_event_ns)))
        if candidate < 0:
            candidate = 0
        self._watermark_ns = max(self._watermark_ns, candidate)

    def watermark_ns(self) -> int:
        """Current monotone watermark in nanoseconds."""
        return self._watermark_ns

    def lag_ms(self, now_ms: int) -> int:
        """Return the wall-clock lag in milliseconds relative to the watermark."""
        if not isinstance(now_ms, int):
            raise WatermarkError("invalid_now_ms")
        wm_ms = self._watermark_ns // 1_000_000
        return max(0, now_ms - wm_ms)

    def late(self, event_time_ns: int) -> bool:
        """Return True if event_time_ns is older than watermark - late_threshold."""
        event_ns = self._coerce_event(event_time_ns)
        if event_ns < 0:
            raise WatermarkError("invalid_event_time")
        threshold_ns = self._watermark_ns - self._late_threshold_ns
        return self._watermark_ns > 0 and event_ns < threshold_ns

    def reset(self) -> None:
        """Clear all state, reverting watermark to zero."""
        self._samples = 0
        self._last_event_ns = None
        self._ewma_ns = None
        self._watermark_ns = 0

    def stats(self) -> Dict[str, float]:
        """Return diagnostic snapshot of EWMA, watermark, and sample counts."""
        return {
            "samples": self._samples,
            "ewma_ns": int(self._ewma_ns) if self._ewma_ns is not None else 0,
            "watermark_ns": self._watermark_ns,
            "last_event_ns": self._last_event_ns or 0,
            "late_threshold_ns": self._late_threshold_ns,
        }

    # ------------------------------------------------------------------ helpers

    def _coerce_event(self, event_time_ns: int) -> int:
        if isinstance(event_time_ns, bool) or not isinstance(event_time_ns, int):
            raise WatermarkError("invalid_event_time")
        return event_time_ns
