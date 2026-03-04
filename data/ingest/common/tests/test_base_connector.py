from __future__ import annotations

import gzip
import io
import threading
import time
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.base_connector import BaseConnector
from data.ingest.common.checkpoint import Checkpoint, CheckpointError
from data.ingest.common.chunker import Chunker
from data.ingest.common.writer import Writer, WriterError
from data.ingest.common.uid import build_uid


class MemStorage:
    def __init__(self):
        self.blobs: dict[str, tuple[bytes, dict]] = {}

    def put_bytes(self, uri: str, data: bytes, metadata: dict | None = None) -> None:
        self.blobs[uri] = (bytes(data), metadata or {})

    def copy(self, src_uri: str, dst_uri: str, metadata: dict | None = None) -> None:
        data, meta = self.blobs[src_uri]
        new_meta = dict(meta)
        if metadata:
            new_meta.update(metadata)
        self.blobs[dst_uri] = (data, new_meta)

    def delete(self, uri: str) -> None:
        self.blobs.pop(uri, None)


class MemKV:
    def __init__(self):
        self.store: dict[str, bytes] = {}

    def get(self, key: str):
        return self.store.get(key)

    def put_atomic(self, key: str, value: bytes):
        self.store[key] = bytes(value)


class FakeClient:
    def __init__(self, messages):
        self.messages = list(messages)
        self._cursor = None

    def fetch(self):
        for msg in self.messages:
            self._cursor = msg["cursor"]
            yield msg

    def cursor(self):
        return self._cursor

    def stop(self):
        pass


class SlowClient(FakeClient):
    def __init__(self, messages, pause_after=2):
        super().__init__(messages)
        self._stop = False
        self._pause_after = pause_after

    def fetch(self):
        for idx, msg in enumerate(self.messages):
            if self._stop:
                break
            self._cursor = msg["cursor"]
            yield msg
            if idx + 1 >= self._pause_after:
                while not self._stop:
                    time.sleep(0.01)
        while not self._stop:
            time.sleep(0.01)

    def stop(self):
        self._stop = True


class SimpleConnector(BaseConnector):
    def __init__(self, *, client, **kwargs):
        super().__init__(client=client, **kwargs)

    def parse(self, raw_msg):
        if raw_msg.get("error"):
            raise ValueError("bad message")
        if raw_msg.get("drop"):
            return None
        record = {
            "event_time_ns": raw_msg["event_time_ns"],
            "symbol": raw_msg.get("symbol", "BTC-USD"),
            "venue": raw_msg.get("venue", "COINBASE"),
            "price": raw_msg.get("price", "1"),
            "size": raw_msg.get("size", "1"),
            "vendor_trade_id": raw_msg.get("vendor_trade_id"),
            "vendor_seq": raw_msg.get("vendor_seq"),
        }
        return record


class MetricsStub:
    def __init__(self):
        self.counts = []

    def incr(self, name, value=1, tags=None):
        self.counts.append((name, value, tags or {}))

    def gauge(self, name, value, tags=None):
        self.counts.append((name, value, tags or {}))

    def histogram(self, name, value, tags=None):
        self.counts.append((name, value, tags or {}))


class DeduperStub:
    def __init__(self):
        self._seen = set()

    def seen(self, uid):
        if uid in self._seen:
            return True
        self._seen.add(uid)
        return False


class FlakyWriter:
    def __init__(self, writer: Writer, fail_times: int = 1):
        self._writer = writer
        self._remaining_failures = fail_times

    def flush(self, records, meta, part_seq=None):
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise WriterError("boom")
        return self._writer.flush(records, meta, part_seq=part_seq)

    @property
    def schema_ver(self):
        return self._writer.schema_ver


def make_writer(storage):
    return Writer(storage, "mem://lake", "COINBASE", "TRADES", schema_ver="v1")


def make_chunker():
    return Chunker(max_rows=3, max_bytes=1_000_000, max_seconds=3600)


def make_checkpoint():
    return Checkpoint(MemKV(), "ingest/COINBASE/TRADES/connector")


def base_meta(records):
    return [
        {
            "cursor": f"cursor-{i}",
            "event_time_ns": (i + 1) * 100,
            "vendor_trade_id": f"t{i}",
            "price": "1.0",
            "size": "0.1",
        }
        for i in range(records)
    ]


def decompress(data):
    buf = io.BytesIO(data)
    with gzip.GzipFile(fileobj=buf, mode="rb") as fh:
        return fh.read()


def test_happy_path_end_to_end():
    storage = MemStorage()
    writer = make_writer(storage)
    checkpoint = make_checkpoint()
    client = FakeClient(base_meta(3))
    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=client,
        writer=writer,
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=make_chunker(),
        now_ms_callable=lambda: 1,
    )

    connector.run_forever()
    connector.shutdown()

    assert len(storage.blobs) == 1
    final_uri = next(iter(storage.blobs.keys()))
    _, meta = storage.blobs[final_uri]
    assert meta["row_count"] == "3"

    state = checkpoint.load()
    assert state["last_final_uri"] == final_uri
    assert state["max_event_time_ns"] == 300


def test_replay_idempotency_payload():
    messages = base_meta(2)

    storage1 = MemStorage()
    connector1 = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=make_writer(storage1),
        checkpoint=make_checkpoint(),
        uid_builder=build_uid,
        chunker=make_chunker(),
        now_ms_callable=lambda: 1,
    )
    connector1.run_forever()
    connector1.shutdown()
    uri1 = next(iter(storage1.blobs))
    payload1 = decompress(storage1.blobs[uri1][0])

    storage2 = MemStorage()
    connector2 = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=make_writer(storage2),
        checkpoint=make_checkpoint(),
        uid_builder=build_uid,
        chunker=make_chunker(),
        now_ms_callable=lambda: 1,
    )
    connector2.run_forever()
    connector2.shutdown()
    uri2 = next(iter(storage2.blobs))
    payload2 = decompress(storage2.blobs[uri2][0])

    assert payload1 == payload2


def test_parse_error_increments_metrics():
    storage = MemStorage()
    metrics = MetricsStub()
    messages = [
        {"cursor": "c1", "event_time_ns": 100, "vendor_trade_id": "t0"},
        {"cursor": "c2", "event_time_ns": 200, "vendor_trade_id": "t1", "error": True},
    ]

    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=make_writer(storage),
        checkpoint=make_checkpoint(),
        uid_builder=build_uid,
        chunker=make_chunker(),
        metrics=metrics,
        now_ms_callable=lambda: 1,
    )
    connector.run_forever()
    connector.shutdown()

    parse_errors = [
        c for c in metrics.counts if c[0] == "ingest.errors_total" and c[2].get("class") == "parse"
    ]
    assert parse_errors


def test_checkpoint_monotonicity_guard():
    storage = MemStorage()
    kv = MemKV()
    checkpoint = Checkpoint(kv, "ingest/COINBASE/TRADES/connector")
    checkpoint.save(
        {
            "version": 1,
            "source": "COINBASE",
            "dataset": "TRADES",
            "connector_id": "connector",
            "vendor_cursor": "cursor-100",
            "max_event_time_ns": 300,
            "last_final_uri": "mem://lake/part-300-000001.json.gz",
            "schema_ver": "v1",
            "git_sha": "dev",
            "saved_at_ms": 123,
        }
    )

    messages = [
        {"cursor": "c1", "event_time_ns": 100, "vendor_trade_id": "t0"},
    ]
    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=make_writer(storage),
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=make_chunker(),
        now_ms_callable=lambda: 1,
    )

    with pytest.raises(CheckpointError):
        connector.run_forever()


def test_flush_failure_retry_behavior():
    storage = MemStorage()
    writer = make_writer(storage)
    flaky = FlakyWriter(writer, fail_times=1)
    checkpoint = make_checkpoint()
    messages = base_meta(2)

    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=flaky,
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=make_chunker(),
        now_ms_callable=lambda: 1,
    )
    connector.run_forever()
    connector.shutdown()

    assert len(storage.blobs) == 1
    state = checkpoint.load()
    assert state["max_event_time_ns"] == 200


def test_shutdown_flushes_buffer():
    storage = MemStorage()
    checkpoint = make_checkpoint()
    client = SlowClient(base_meta(2), pause_after=2)
    chunker = Chunker(max_rows=10, max_bytes=1_000_000, max_seconds=3600)
    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=client,
        writer=make_writer(storage),
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=chunker,
        now_ms_callable=lambda: 1,
    )

    thread = threading.Thread(target=connector.run_forever)
    thread.start()
    time.sleep(0.05)
    connector.shutdown()
    thread.join(timeout=1)

    assert len(storage.blobs) == 1
    state = checkpoint.load()
    assert state["max_event_time_ns"] == 200


def test_deduper_skips_duplicates():
    storage = MemStorage()
    messages = [
        {
            "cursor": "c1",
            "event_time_ns": 100,
            "vendor_trade_id": "dup",
            "price": "1",
            "size": "1",
        },
        {
            "cursor": "c2",
            "event_time_ns": 100,
            "vendor_trade_id": "dup",
            "price": "1",
            "size": "1",
        },
    ]

    deduper = DeduperStub()

    connector = SimpleConnector(
        name="demo",
        source="COINBASE",
        dataset="TRADES",
        connector_id="connector",
        client=FakeClient(messages),
        writer=make_writer(storage),
        checkpoint=make_checkpoint(),
        uid_builder=build_uid,
        chunker=Chunker(max_rows=1, max_bytes=1_000_000, max_seconds=3600),
        deduper=deduper,
        now_ms_callable=lambda: 1,
    )

    connector.run_forever()
    connector.shutdown()

    assert len(storage.blobs) == 1
    uri = next(iter(storage.blobs))
    data = decompress(storage.blobs[uri][0]).decode().strip().splitlines()
    assert len(data) == 1
