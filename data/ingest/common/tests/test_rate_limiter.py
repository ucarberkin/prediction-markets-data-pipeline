from __future__ import annotations

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.rate_limiter import Pacer, RateLimitError, TokenBucket


class ManualClock:
    def __init__(self, start: float = 0.0):
        self.time = start

    def __call__(self) -> float:
        return self.time

    def advance(self, seconds: float) -> None:
        self.time += seconds


def test_allow_within_burst():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=10, burst=5, clock=clock)
    assert all(bucket.allow() for _ in range(5))
    assert bucket.allow() is False


def test_refill_over_time():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=2, burst=4, clock=clock)
    bucket.allow()
    bucket.allow()
    clock.advance(1.0)
    assert bucket.allow() is True
    assert bucket.stats()["tokens"] <= 4


def test_when_computes_earliest_time():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=1, burst=1, clock=clock)
    bucket.allow()
    assert abs(bucket.when() - 1.0) < 1e-9


def test_pacer_enforces_spacing():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=1, burst=1, clock=clock)
    pacer = Pacer(bucket, min_interval_s=0.5)
    assert pacer.next_delay_s() == 0
    pacer.record()
    delay = pacer.next_delay_s()
    assert abs(delay - 1.0) < 1e-9
    clock.advance(1.0)
    pacer.record()


def test_leak_clamp():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=100, burst=10, clock=clock)
    bucket.leak_to(5)
    assert bucket.allow(tokens=10) is True
    assert abs(bucket.when() - 0.2) < 1e-6


def test_invalid_config():
    clock = ManualClock()
    with pytest.raises(RateLimitError):
        TokenBucket(0, 1, clock=clock)
    with pytest.raises(RateLimitError):
        TokenBucket(10, 0, clock=clock)


def test_record_misuse_detected():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=1, burst=1, clock=clock)
    pacer = Pacer(bucket)
    pacer.record()
    with pytest.raises(RateLimitError):
        pacer.record()


def test_acquire_blocks_and_records():
    clock = ManualClock()
    bucket = TokenBucket(rate_per_sec=10, burst=2, clock=clock)
    pacer = Pacer(bucket, min_interval_s=0.1)

    # First acquire should work immediately
    pacer.acquire()
    assert bucket.stats()["tokens"] == 1  # Consumed 1 token

    # Advance clock to satisfy min_interval (also refills 1 token)
    clock.advance(0.1)  # Refills: 0.1s * 10/s = 1 token

    # Second acquire should work (bucket refilled)
    pacer.acquire()
    assert bucket.stats()["tokens"] == 1  # 1 (before) + 1 (refilled) - 1 (consumed) = 1

    # Verify the method integrated correctly
    assert hasattr(pacer, 'acquire')
    assert callable(pacer.acquire)
