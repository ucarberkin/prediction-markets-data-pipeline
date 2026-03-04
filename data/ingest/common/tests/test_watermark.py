from __future__ import annotations

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.watermark import Watermark, WatermarkError


def test_warmup_requires_min_samples():
    wm = Watermark(min_samples=3)
    wm.update(1_000)
    wm.update(2_000)
    assert wm.watermark_ns() == 0
    wm.update(3_000)
    assert wm.watermark_ns() > 0


def test_monotone_watermark():
    wm = Watermark(min_samples=1)
    wm.update(2_000_000_000)
    w1 = wm.watermark_ns()
    wm.update(1_900_000_000)
    assert wm.watermark_ns() >= w1


def test_ewma_moves_toward_new_data():
    wm = Watermark(min_samples=1, half_life_s=1.0)
    wm.update(1_000_000_000)
    w1 = wm.watermark_ns()
    wm.update(2_000_000_000)
    assert wm.watermark_ns() > w1


def test_late_classification():
    wm = Watermark(min_samples=1, late_threshold_ms=5_000)
    base = 1_000_000_000_000_000_000
    wm.update(base)
    assert wm.late(base - 6_000_000_000) is True
    assert wm.late(base - 1_000_000_000) is False


def test_lag_ms_safe_on_zero_watermark():
    wm = Watermark(min_samples=10)
    assert wm.watermark_ns() == 0
    assert wm.lag_ms(now_ms=123_456) == 123_456


def test_outlier_drop_too_old():
    wm = Watermark(min_samples=1, outlier_max_delay_s=60)
    wm.update(10_000_000_000)
    w = wm.watermark_ns()
    wm.update(10_000_000_000 - 120_000_000_000)
    assert wm.watermark_ns() == w


def test_future_clamp():
    wm = Watermark(min_samples=1, outlier_max_future_s=5)
    wm.update(1_000_000_000)
    wm.update(1_000_000_000 + 10_000_000_000)
    assert wm.watermark_ns() <= 1_000_000_000 + 5_000_000_000


def test_reset_clears_state():
    wm = Watermark(min_samples=1)
    wm.update(1_000)
    assert wm.watermark_ns() > 0
    wm.reset()
    assert wm.watermark_ns() == 0
    assert wm.stats()["samples"] == 0


def test_config_validation_and_invalid_events():
    with pytest.raises(WatermarkError):
        Watermark(half_life_s=0)
    with pytest.raises(WatermarkError):
        Watermark(late_threshold_ms=0)
    wm = Watermark()
    with pytest.raises(WatermarkError):
        wm.update(-1)
