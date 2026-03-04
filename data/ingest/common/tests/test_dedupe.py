from __future__ import annotations

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.dedupe import Dedupe, DedupeError


def test_happy_path_insert_and_duplicate():
    dedupe = Dedupe(window_size=3, bloom_bits_per_key=8)
    uid = bytes.fromhex("00" * 32)
    assert dedupe.seen(uid) is False
    assert dedupe.seen(uid) is True


def test_hex_input_accepted():
    dedupe = Dedupe()
    hx = "11" * 32
    assert dedupe.seen(hx) is False
    assert dedupe.seen(bytes.fromhex(hx)) is True


def test_eviction_behavior():
    dedupe = Dedupe(window_size=2, bloom_bits_per_key=8)
    u1, u2, u3 = [i.to_bytes(32, "big") for i in (1, 2, 3)]
    dedupe.seen(u1)
    dedupe.seen(u2)
    assert dedupe.seen(u1) is True
    dedupe.seen(u3)
    assert dedupe.seen(u1) is False


def test_bloom_does_not_drop_unique_keys():
    dedupe = Dedupe(window_size=4, bloom_bits_per_key=2)
    for i in range(50):
        uid = i.to_bytes(32, "big")
        assert dedupe.seen(uid) is False


def test_reset_clears_state():
    dedupe = Dedupe(window_size=2)
    uid = (123).to_bytes(32, "big")
    dedupe.seen(uid)
    assert dedupe.seen(uid) is True
    dedupe.reset()
    assert dedupe.seen(uid) is False


def test_invalid_inputs_raise():
    dedupe = Dedupe()
    with pytest.raises(DedupeError):
        dedupe.seen(b"short")
    with pytest.raises(DedupeError):
        Dedupe(window_size=0)


def test_stats_report_counts_and_bounds():
    dedupe = Dedupe(window_size=2, bloom_bits_per_key=8)
    u = bytes.fromhex("aa" * 32)
    assert dedupe.seen(u) is False
    assert dedupe.seen(u) is True
    stats = dedupe.stats()
    assert stats["inserted"] == 1
    assert stats["duplicates"] == 1
    assert stats["lru_size"] == 1
    assert 0.0 <= stats["bloom_fp_rate_est"] <= 1.0

