from __future__ import annotations

import gzip
import hashlib
import io
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.writer import Writer, WriterError


class MemStorage:
    def __init__(self):
        self.blobs: dict[str, tuple[bytes, dict]] = {}
        self.history: list[tuple] = []

    def put_bytes(self, uri: str, data: bytes, metadata: dict | None = None) -> None:
        self.history.append(("put_bytes", uri))
        self.blobs[uri] = (bytes(data), metadata or {})

    def copy(self, src_uri: str, dst_uri: str, metadata: dict | None = None) -> None:
        self.history.append(("copy", src_uri, dst_uri))
        data, meta = self.blobs[src_uri]
        merged = dict(meta)
        if metadata:
            merged.update(metadata)
        self.blobs[dst_uri] = (data, merged)

    def delete(self, uri: str) -> None:
        self.history.append(("delete", uri))
        self.blobs.pop(uri, None)


def base_meta(**overrides):
    meta = {
        "row_count": 2,
        "byte_count": 10,
        "min_event_time_ns": 1000,
        "max_event_time_ns": 2000,
        "opened_at_s": 1.0,
        "closed_at_s": 2.0,
    }
    meta.update(overrides)
    return meta


def test_happy_path_deterministic_payload():
    storage = MemStorage()
    writer = Writer(
        storage,
        "mem://lake",
        "COINBASE",
        "TRADES",
        schema_ver="v1",
        connector_ver="c1",
    )
    records = [{"event_time_ns": 1000, "a": 1}, {"event_time_ns": 2000, "a": 2}]
    meta = base_meta()
    uri, mout = writer.flush(records, meta, part_seq="000001")

    assert uri.startswith(
        "mem://lake/raw/COINBASE/TRADES/dt=1970-01-01/hour=00/part-2000-000001.json.gz"
    )
    data_gz, hdr = storage.blobs[uri]
    assert hdr["row_count"] == "2"
    assert mout["row_count_written"] == 2
    assert mout["payload_sha256"] == hdr["payload_sha256"]
    assert mout["schema_ver"] == "v1"
    assert mout["connector_ver"] == "c1"

    uri2, _ = writer.flush(records, meta, part_seq="000002")
    data_gz2, _ = storage.blobs[uri2]
    assert data_gz2 == data_gz


def test_row_count_mismatch_detection():
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "SRC", "DS")
    records = [{"event_time_ns": 1}]
    bad_meta = base_meta(row_count=2, min_event_time_ns=1, max_event_time_ns=1)
    with pytest.raises(WriterError):
        writer.flush(records, bad_meta, part_seq="000001")


def test_empty_chunk_rejected():
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "SRC", "DS")
    empty_meta = base_meta(row_count=0, min_event_time_ns=0, max_event_time_ns=0)
    with pytest.raises(WriterError):
        writer.flush([], empty_meta, part_seq="000001")


def test_custom_partitioner_path():
    def part(event_time_ns: int) -> str:
        return "venue=FOO/"

    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "SRC", "DS", partitioner=part)
    meta = base_meta(row_count=1, min_event_time_ns=3, max_event_time_ns=3)
    records = [{"event_time_ns": 3}]
    uri, _ = writer.flush(records, meta, part_seq="000001")
    assert "/venue=FOO/" in uri


def test_temp_to_final_publication():
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "SRC", "DS")
    meta = base_meta(row_count=1, min_event_time_ns=5, max_event_time_ns=5)
    records = [{"event_time_ns": 5}]
    uri, _ = writer.flush(records, meta, part_seq="000001")

    puts = [h for h in storage.history if h[0] == "put_bytes"]
    copies = [h for h in storage.history if h[0] == "copy"]
    deletes = [h for h in storage.history if h[0] == "delete"]

    assert len(puts) == 1 and len(copies) == 1 and len(deletes) == 1
    temp_uri = puts[0][1]
    assert "/_tmp/" in temp_uri
    assert copies[0][1] == temp_uri
    assert copies[0][2] == uri
    assert deletes[0][1] == temp_uri
    assert temp_uri not in storage.blobs


def test_deterministic_gzip_and_sha():
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "SRC", "DS")
    meta = base_meta(row_count=1, min_event_time_ns=1, max_event_time_ns=1)
    records = [{"event_time_ns": 1, "x": "y"}]
    uri, mout = writer.flush(records, meta, part_seq="000001")

    data_gz, _ = storage.blobs[uri]
    buf = io.BytesIO(data_gz)
    with gzip.GzipFile(fileobj=buf, mode="rb") as fh:
        raw = fh.read()
    assert hashlib.sha256(raw).hexdigest() == mout["payload_sha256"]
