from __future__ import annotations

import gzip
import hashlib
import io
import json
from pathlib import Path
import sys
from typing import Any, List, Mapping

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.dlq import DLQ, DLQError
from data.ingest.common.tests.storage_mem import MemStorage


class ManualClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _read_jsonl(storage: MemStorage, uri: str) -> List[Mapping[str, Any]]:
    data_gz, _ = storage.blobs[uri]
    buf = io.BytesIO(data_gz)
    docs: List[Mapping[str, Any]] = []
    with gzip.GzipFile(fileobj=buf, mode="rb") as fh:
        for line in fh:
            docs.append(json.loads(line))
    return docs


def _raw_payload(storage: MemStorage, uri: str) -> bytes:
    data_gz, _ = storage.blobs[uri]
    buf = io.BytesIO(data_gz)
    with gzip.GzipFile(fileobj=buf, mode="rb") as fh:
        return fh.read()


def _last_final_uri(storage: MemStorage) -> str:
    copies = [entry for entry in storage.history if entry[0] == "copy"]
    assert copies, "no published objects"
    return copies[-1][2]


def test_flush_by_rows_happy_path():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(
        storage,
        "mem://lake",
        "TRADES",
        max_rows=3,
        clock=clock,
        connector_id="conn.ws",
        source="KALSHI",
    )

    for i in range(3):
        dlq.write({"source": "KALSHI", "idx": i}, "missing_field")
        clock.advance(1)

    uri = _last_final_uri(storage)
    assert "/raw/_dlq/TRADES/" in uri
    assert "/reason=missing_field/" in uri

    docs = _read_jsonl(storage, uri)
    assert len(docs) == 3
    assert all(doc["dlq_reason"] == "missing_field" for doc in docs)
    assert all(doc["dlq_dataset"] == "TRADES" for doc in docs)
    assert all(doc["dlq_source"] == "KALSHI" for doc in docs)
    assert all(doc["dlq_connector_id"] == "conn.ws" for doc in docs)

    payload = _raw_payload(storage, uri)
    sha = hashlib.sha256(payload).hexdigest()
    _, headers = storage.blobs[uri]
    assert headers["row_count"] == "3"
    assert headers["payload_sha256"] == sha
    assert float(headers["opened_at_s"]) <= float(headers["closed_at_s"])


def test_flush_by_bytes_threshold():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", max_bytes=50, clock=clock)
    dlq.write({"source": "SRC", "payload": "x" * 128}, "missing_field")

    uri = _last_final_uri(storage)
    docs = _read_jsonl(storage, uri)
    assert len(docs) == 1
    assert docs[0]["payload"] == "x" * 128
    assert dlq.stats()["row_count"] == 0


def test_flush_by_time_threshold():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", max_seconds=10, clock=clock)

    dlq.write({"source": "SRC", "id": 1}, "missing_field")
    clock.advance(15)
    dlq.write({"source": "SRC", "id": 2}, "missing_field")

    uri = _last_final_uri(storage)
    _, headers = storage.blobs[uri]
    assert float(headers["opened_at_s"]) < float(headers["closed_at_s"])
    docs = _read_jsonl(storage, uri)
    assert [doc["id"] for doc in docs] == [1, 2]


def test_reason_sanitization_and_dominant_partition():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", max_rows=3, clock=clock)

    dlq.write({"source": "SRC", "id": 1}, "missing_field")
    dlq.write({"source": "SRC", "id": 2}, "bad type")
    dlq.write({"source": "SRC", "id": 3}, "missing_field")

    uri = _last_final_uri(storage)
    assert "/reason=missing_field/" in uri

    docs = _read_jsonl(storage, uri)
    reasons = [doc["dlq_reason"] for doc in docs]
    assert reasons == ["missing_field", "other", "missing_field"]


def test_flush_noop_on_empty_buffer():
    storage = MemStorage()
    dlq = DLQ(storage, "mem://lake", "TRADES", max_rows=1)
    uri, meta = dlq.flush()
    assert uri == ""
    assert meta == {}
    assert not storage.history


def test_storage_exception_drops_buffer_and_raises():
    class FailingStorage(MemStorage):
        def put_bytes(self, uri: str, data: bytes, metadata=None) -> None:  # type: ignore[override]
            raise RuntimeError("boom")

    storage = FailingStorage()
    dlq = DLQ(storage, "mem://lake", "TRADES", max_rows=1)

    with pytest.raises(DLQError) as excinfo:
        dlq.write({"source": "SRC"}, "missing_field")
    assert str(excinfo.value).startswith("storage:")
    assert dlq.stats()["row_count"] == 0


def test_deterministic_gzip_and_sha():
    def produce():
        storage = MemStorage()
        clock = ManualClock()
        dlq = DLQ(storage, "mem://lake", "TRADES", clock=clock)
        dlq.write({"source": "SRC", "id": 1}, "missing_field")
        dlq.write({"source": "SRC", "id": 2}, "missing_field")
        uri, meta = dlq.flush()
        payload = storage.blobs[uri][0]
        return uri, payload, meta["payload_sha256"]

    uri1, payload1, sha1 = produce()
    uri2, payload2, sha2 = produce()

    assert uri1 == uri2
    assert payload1 == payload2
    assert sha1 == sha2


def test_close_is_idempotent():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", clock=clock)
    dlq.write({"source": "SRC"}, "missing_field")
    dlq.close()
    dlq.close()

    copies = [entry for entry in storage.history if entry[0] == "copy"]
    assert len(copies) == 1


def test_stats_reflect_buffer_state():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", clock=clock)
    dlq.write({"source": "SRC"}, "missing_field")
    stats = dlq.stats()
    assert stats["row_count"] == 1
    assert stats["byte_count"] > 0
    assert stats["opened_at_s"] == 0.0
    assert stats["dominant_reason"] == "missing_field"

    dlq.flush()
    assert dlq.stats()["row_count"] == 0


def test_reasons_set_cap_enforced():
    storage = MemStorage()
    clock = ManualClock()
    dlq = DLQ(storage, "mem://lake", "TRADES", clock=clock, max_rows=25)
    for i in range(20):
        reason = f"r{i:02d}"
        dlq.write({"source": "SRC", "i": i}, reason)

    uri, meta = dlq.flush()
    _, headers = storage.blobs[uri]
    assert meta["reasons_set_size"] == 16
    assert headers["reasons_set_size"] == "16"
