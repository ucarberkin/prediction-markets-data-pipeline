from __future__ import annotations

import time
from typing import Callable, Dict, Optional


class RateLimitError(RuntimeError):
    """Raised for invalid rate limiter configuration or misuse."""


class TokenBucket:
    def __init__(
        self,
        rate_per_sec: float,
        burst: int,
        clock: Optional[Callable[[], float]] = None,
    ):
        if rate_per_sec <= 0 or burst <= 0:
            raise RateLimitError("invalid_config")
        self._rate_per_sec = float(rate_per_sec)
        self._burst = int(burst)
        self._clock = clock or time.monotonic
        self._tokens = float(self._burst)
        self._last_refill = self._clock()

    def allow(self, tokens: float = 1.0) -> bool:
        """Refill, then try to consume tokens. Return True if consumed."""
        if tokens <= 0:
            raise RateLimitError("invalid_tokens")
        now = self._refill()
        if self._tokens >= tokens:
            self._tokens -= tokens
            return True
        return False

    def when(self, tokens: float = 1.0) -> float:
        """Return earliest epoch when tokens will be available."""
        if tokens <= 0:
            raise RateLimitError("invalid_tokens")
        now = self._refill()
        if self._tokens >= tokens:
            return now
        needed = tokens - self._tokens
        wait = needed / self._rate_per_sec
        return now + wait

    def leak_to(self, max_per_sec: float) -> None:
        """Clamp effective rate to <= max_per_sec."""
        if max_per_sec <= 0:
            raise RateLimitError("invalid_config")
        self._rate_per_sec = min(self._rate_per_sec, float(max_per_sec))

    def stats(self) -> Dict[str, float]:
        """Return current bucket snapshot."""
        now = self._refill()
        return {
            "tokens": self._tokens,
            "burst": float(self._burst),
            "rate_per_sec": self._rate_per_sec,
            "now": now,
        }

    @property
    def clock(self) -> Callable[[], float]:
        return self._clock

    # ------------------------------------------------------------------ helpers

    def _refill(self) -> float:
        now = self._clock()
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(
                float(self._burst), self._tokens + elapsed * self._rate_per_sec
            )
            self._last_refill = now
        return now


class Pacer:
    def __init__(self, bucket: TokenBucket, min_interval_s: float = 0.0):
        if min_interval_s < 0:
            raise RateLimitError("invalid_config")
        self._bucket = bucket
        self._clock = bucket.clock
        self._min_interval_s = float(min_interval_s)
        self._last_emit: Optional[float] = None

    def next_delay_s(self, tokens: float = 1.0) -> float:
        now = self._clock()
        bucket_ready = max(0.0, self._bucket.when(tokens) - now)
        interval_ready = 0.0
        if self._last_emit is not None:
            interval_ready = max(0.0, self._min_interval_s - (now - self._last_emit))
        return max(bucket_ready, interval_ready)

    def record(self, tokens: float = 1.0) -> None:
        now = self._clock()
        if self._last_emit is not None:
            remaining = self._min_interval_s - (now - self._last_emit)
            if remaining > 1e-9:
                raise RateLimitError("early_record")
        if not self._bucket.allow(tokens):
            raise RateLimitError("early_record")
        self._last_emit = now

    def should_wait(self, tokens: float = 1.0) -> bool:
        return self.next_delay_s(tokens) > 0.0

    def acquire(self, tokens: float = 1.0) -> None:
        """Block until rate limit allows, then record acquisition.

        Convenience method for blocking rate limiter patterns. Combines
        next_delay_s(), sleep(), and record() into a single call.

        This method is designed for integration with systems that expect
        blocking rate limiters (like base_connector). It will sleep the
        thread if necessary to enforce both the token bucket rate and
        the minimum interval constraint.

        Args:
            tokens: Number of tokens to acquire (default: 1.0)

        Example:
            bucket = TokenBucket(rate_per_sec=10, burst=20)
            pacer = Pacer(bucket, min_interval_s=0.1)

            for request in requests:
                pacer.acquire()  # Blocks until rate limit allows
                make_api_call(request)
        """
        delay = self.next_delay_s(tokens)
        if delay > 0:
            time.sleep(delay)
        self.record(tokens)
