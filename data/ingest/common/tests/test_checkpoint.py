from __future__ import annotations

import json
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.checkpoint import Checkpoint, CheckpointError


class MemKV:
    def __init__(self):
        self.store: dict[str, bytes] = {}
        self.fail_put = False

    def get(self, key: str):
        return self.store.get(key)

    def put_atomic(self, key: str, value: bytes):
        if self.fail_put:
            raise IOError("simulated failure")
        self.store[key] = bytes(value)


def make_state(**overrides):
    state = {
        "version": 1,
        "source": "COINBASE",
        "dataset": "TRADES",
        "connector_id": "coinbase.trades.ws",
        "vendor_cursor": "cursor",
        "max_event_time_ns": 100,
        "last_final_uri": "s3://lake/raw/part-100-000001.json.gz",
        "schema_ver": "v1",
        "git_sha": "abc123",
        "saved_at_ms": 200,
    }
    state.update(overrides)
    return state


def test_round_trip_load_save():
    kv = MemKV()
    cp = Checkpoint(kv, "ingest/test")
    assert cp.load() is None

    state = make_state()
    cp.save(state)

    loaded = cp.load()
    assert loaded == state


def test_monotone_advance_rules():
    kv = MemKV()
    cp = Checkpoint(kv, "ingest/test")
    cp.save(make_state(max_event_time_ns=100))

    with pytest.raises(CheckpointError, match="nonmonotone:max_event_time_ns"):
        cp.save(make_state(max_event_time_ns=99))

    cp.save(make_state(max_event_time_ns=100))
    cp.save(make_state(max_event_time_ns=101))


def test_validation_errors():
    kv = MemKV()
    cp = Checkpoint(kv, "ingest/test")

    bad_state = make_state()
    del bad_state["vendor_cursor"]
    with pytest.raises(CheckpointError, match="missing:vendor_cursor"):
        cp.save(bad_state)

    with pytest.raises(CheckpointError, match="invalid:max_event_time_ns"):
        cp.save(make_state(max_event_time_ns=0))

    with pytest.raises(CheckpointError, match="invalid:max_event_time_ns"):
        cp.save(make_state(max_event_time_ns="abc"))

    with pytest.raises(CheckpointError, match="invalid:last_final_uri"):
        cp.save(make_state(last_final_uri=""))

    with pytest.raises(CheckpointError, match="invalid:version"):
        cp.save(make_state(version=2))


def test_atomicity_on_store_failure():
    kv = MemKV()
    cp = Checkpoint(kv, "ingest/test")
    cp.save(make_state(max_event_time_ns=100))

    kv.fail_put = True
    with pytest.raises(CheckpointError, match="store:"):
        cp.save(make_state(max_event_time_ns=101))
    kv.fail_put = False

    loaded = cp.load()
    assert loaded["max_event_time_ns"] == 100


def test_idempotent_save():
    kv = MemKV()
    cp = Checkpoint(kv, "ingest/test")
    state = make_state(max_event_time_ns=50)
    cp.save(state)
    cp.save(state)
    loaded = cp.load()
    assert loaded == state
