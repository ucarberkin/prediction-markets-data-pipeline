from __future__ import annotations

from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.chunker import Chunker, ChunkerError


def test_rows_trigger_and_metadata():
    clock = lambda: 1000.0
    chunker = Chunker(max_rows=3, max_bytes=10_000, max_seconds=3600, clock=clock)
    for i in range(3):
        chunker.append({"event_time_ns": i + 1})

    assert chunker.should_flush() is True
    records, meta = chunker.drain()
    assert len(records) == 3
    assert meta["row_count"] == 3
    assert meta["min_event_time_ns"] == 1
    assert meta["max_event_time_ns"] == 3
    assert meta["opened_at_s"] == 1000.0
    assert chunker.is_empty() is True


def test_bytes_trigger():
    chunker = Chunker(
        max_rows=1_000_000, max_bytes=50, max_seconds=3600, clock=lambda: 0.0
    )
    chunker.append({"event_time_ns": 1, "a": "x" * 60})
    assert chunker.should_flush() is True


def test_time_trigger():
    clock_state = [0.0]

    def clock():
        return clock_state[0]

    chunker = Chunker(
        max_rows=1_000_000, max_bytes=1_000_000, max_seconds=10, clock=clock
    )
    chunker.append({"event_time_ns": 1})
    assert chunker.should_flush() is False
    clock_state[0] = 11.0
    assert chunker.should_flush() is True


def test_stats_snapshot():
    chunker = Chunker(10, 10_000, 60, clock=lambda: 1.0)
    chunker.append({"event_time_ns": 5})
    stats = chunker.stats()
    assert stats["row_count"] == 1
    assert stats["min_event_time_ns"] == 5
    assert stats["opened_at_s"] == 1.0


def test_reset_semantics():
    chunker = Chunker(2, 10_000, 60, clock=lambda: 5.0)
    chunker.append({"event_time_ns": 10})
    chunker.append({"event_time_ns": 20})
    chunker.drain()
    assert chunker.is_empty()
    assert chunker.age_seconds() == 0


def test_invalid_limits():
    with pytest.raises(ChunkerError):
        Chunker(0, 10, 10)
    with pytest.raises(ChunkerError):
        Chunker(10, 0, 10)
    with pytest.raises(ChunkerError):
        Chunker(10, 10, 0)


def test_invalid_event_time():
    chunker = Chunker(10, 10_000, 60)
    with pytest.raises(ChunkerError):
        chunker.append({"event_time_ns": "not-int"})


def test_monotone_counters():
    chunker = Chunker(10, 1000, 60)
    chunker.append({"event_time_ns": 7})
    chunker.append({"event_time_ns": 3})
    stats = chunker.stats()
    assert stats["min_event_time_ns"] == 3
    assert stats["max_event_time_ns"] == 7
