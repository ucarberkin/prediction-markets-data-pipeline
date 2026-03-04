from __future__ import annotations

import json
import threading
import time
from pathlib import Path
import sys
from typing import Any, Dict, List, Mapping, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.chunker import Chunker
from data.ingest.common.uid import build_uid
from data.ingest.common.writer import Writer
from data.ingest.common.checkpoint import Checkpoint
from data.ingest.common.ws_client import WSClient


# ============================================================================
# TEST HELPERS (copied from Kalshi tests, simplified)
# ============================================================================

class ManualClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, duration: float) -> None:
        self.now += duration


class FakeTransport:
    """Fake WebSocket transport for testing."""
    def __init__(self, sessions: List[Dict[str, Any]]):
        self.sessions = list(sessions)
        self.current: Optional[Dict[str, Any]] = None
        self.sent_payloads: List[Mapping[str, Any]] = []

    def open(self, url: str, headers: Mapping[str, str]) -> None:
        if not self.sessions:
            raise RuntimeError("no more sessions")
        session = self.sessions.pop(0)
        self.current = {
            "frames": list(session.get("frames", [])),
            "http_code": session.get("http_code"),
        }

    def send_json(self, payload: Mapping[str, Any]) -> None:
        self.sent_payloads.append(dict(payload))

    def recv(self, timeout_s: float) -> Optional[bytes]:
        if not self.current:
            return None
        frames = self.current["frames"]
        if not frames:
            return None
        frame = frames.pop(0)
        if frame == "__CLOSE__":
            return b""
        # Handle string frames (PING/PONG)
        if isinstance(frame, str):
            return frame.encode("utf-8")
        # Handle dict frames (JSON messages)
        return json.dumps(frame).encode("utf-8")

    def send_ping(self) -> None:
        pass

    def recv_pong(self, timeout_s: float) -> bool:
        return True

    def close(self) -> None:
        pass

    def status(self) -> Mapping[str, Any]:
        if not self.current:
            return {}
        return {"http_code": self.current.get("http_code")}


class MemStorage:
    """In-memory storage for testing."""
    def __init__(self):
        self.blobs: Dict[str, tuple[bytes, Mapping[str, Any]]] = {}

    def put_bytes(self, uri: str, data: bytes, metadata: Optional[Mapping[str, Any]] = None) -> None:
        self.blobs[uri] = (bytes(data), metadata or {})

    def copy(self, src_uri: str, dst_uri: str, metadata: Optional[Mapping[str, Any]] = None) -> None:
        data, meta = self.blobs[src_uri]
        merged = dict(meta)
        if metadata:
            merged.update(metadata)
        self.blobs[dst_uri] = (data, merged)

    def delete(self, uri: str) -> None:
        self.blobs.pop(uri, None)


class MemKV:
    """In-memory key-value store for testing."""
    def __init__(self):
        self.store: Dict[str, bytes] = {}

    def get(self, key: str) -> Optional[bytes]:
        return self.store.get(key)

    def put_atomic(self, key: str, value: bytes) -> None:
        self.store[key] = bytes(value)


# ============================================================================
# TEST DATA HELPERS
# ============================================================================

def make_price_change_frame(
    asset_id: str,
    price: str,
    size: str,
    side: str,
    seq: Optional[int] = None
) -> Dict[str, Any]:
    """Create a Polymarket price_change frame."""
    frame = {
        "event_type": "price_change",
        "price_changes": [
            {
                "asset_id": asset_id,
                "price": price,
                "size": size,
                "side": side,
            }
        ]
    }
    if seq is not None:
        frame["sequence"] = seq
        frame["cursor"] = seq
    return frame


# ============================================================================
# CONNECTOR SETUP HELPERS
# ============================================================================

def make_ws_client(sessions: List[Dict[str, Any]]) -> tuple[WSClient, FakeTransport]:
    """Create WSClient with fake transport for testing."""
    transport = FakeTransport(sessions)
    clock = ManualClock()
    ws = WSClient(
        url="wss://polymarket.example/ws",
        headers={},  # Polymarket doesn't require auth for public orderbook
        subscribe_msg=lambda: {"type": "market", "assets_ids": []},
        resume_fn=None,  # Polymarket doesn't support resume
        transport=transport,
        clock=clock,
        sleeper=clock.sleep,
        ping_interval_s=1000,
        pong_timeout_s=1000,
        session_idle_timeout_s=1000,
        backoff={"base_s": 0, "max_s": 0, "jitter": False, "factor": 1},
    )
    return ws, transport


def make_connector(
    *,
    sessions: List[Dict[str, Any]],
    assets: List[str],
    frame_map: Mapping[str, str],
    chunker_rows: int = 3,
):
    """Create PolymarketWSConnector for testing."""
    # NOTE: This will import PolymarketWSConnector which doesn't exist yet
    # The test will fail until we create the connector class
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    ws_client, transport = make_ws_client(sessions)
    storage = MemStorage()
    writer = Writer(storage, "mem://lake", "POLYMARKET", "TRADES", schema_ver="v1")
    checkpoint = Checkpoint(MemKV(), "ingest/POLYMARKET/TRADES/connector")
    chunker = Chunker(chunker_rows, 1_000_000, 3600)

    connector = PolymarketWSConnector(
        name="polymarket.trades",
        source="POLYMARKET",
        dataset="TRADES",
        connector_id="polymarket.trades.ws",
        ws_client=ws_client,
        writer=writer,
        checkpoint=checkpoint,
        uid_builder=build_uid,
        chunker=chunker,
        symbols=assets,  # Asset IDs to filter
        frame_map=frame_map,
    )
    return connector, storage, checkpoint, transport


def run_connector(connector, until, timeout: float = 1.0) -> None:
    """Run connector in background thread until condition met."""
    thread = threading.Thread(target=connector.run_forever, daemon=True)
    thread.start()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if until():
            break
        time.sleep(0.01)
    connector.shutdown()
    thread.join(timeout=1)


# ============================================================================
# REAL TESTS START HERE
# ============================================================================

# Sample asset ID (Polymarket uses long hex strings)
SAMPLE_ASSET_ID = "12738400802554559497672379469817540080235327726650879236062419586669648172943"

# Frame map defines how to extract fields from Polymarket messages
FRAME_MAP = {
    "symbol": "asset_id",           # Asset ID from price_change
    "price": "price",               # Price field
    "size": "size",                 # Size field
    "side": "side",                 # BUY or SELL
    "event_time_ns": "sequence",    # Use sequence as timestamp (Polymarket doesn't send timestamps)
    "vendor_seq": "sequence",       # Use sequence as vendor ID
    "venue": "const:POLYMARKET",    # Constant value
}


def test_happy_path_price_change_flush():
    """
    Test happy path: Process price_change events, flush to storage, checkpoint.

    This test defines the contract for PolymarketWSConnector:
    - Processes 'price_change' events
    - Extracts data from 'price_changes' array
    - Maps asset_id → symbol, BUY/SELL → side
    - Uses sequence numbers as timestamps (Polymarket doesn't provide event_time)
    - Flushes 3 records to storage
    - Saves checkpoint with correct data
    """
    frames = [
        make_price_change_frame(SAMPLE_ASSET_ID, "0.52", "100", "BUY", seq=1),
        make_price_change_frame(SAMPLE_ASSET_ID, "0.53", "50", "SELL", seq=2),
        make_price_change_frame(SAMPLE_ASSET_ID, "0.51", "75", "BUY", seq=3),
    ]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],
        frame_map=FRAME_MAP,
        chunker_rows=3,
    )

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Verify storage has exactly 1 file
    assert len(storage.blobs) == 1

    # Verify metadata
    final_uri, (data, meta) = next(iter(storage.blobs.items()))
    assert meta["row_count"] == "3"

    # Verify checkpoint
    state = checkpoint.load()
    assert state["last_final_uri"] == final_uri
    assert state["vendor_cursor"] == "3"  # Last sequence number


def test_symbol_filter_drops_mismatched_assets():
    """Test that price changes for non-subscribed assets are dropped."""
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    OTHER_ASSET = "99999999999999999999999999999999999999999999999999999999999999999999999999999"

    class MetricsStub:
        def __init__(self):
            self.counters: List[tuple[str, int, Mapping[str, Any]]] = []
        def incr(self, name: str, value: int = 1, tags: Optional[Mapping[str, Any]] = None) -> None:
            self.counters.append((name, value, tags or {}))

    metrics = MetricsStub()
    frames = [
        make_price_change_frame(OTHER_ASSET, "0.10", "10", "BUY", seq=1),  # Should be dropped
        make_price_change_frame(SAMPLE_ASSET_ID, "0.52", "100", "BUY", seq=2),  # Should pass
    ]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],  # Only subscribe to SAMPLE_ASSET_ID
        frame_map=FRAME_MAP,
        chunker_rows=1,
    )
    connector._metrics = metrics

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Only 1 record should be stored (the matching asset)
    assert len(storage.blobs) == 1
    final_uri, (data, meta) = next(iter(storage.blobs.items()))
    assert meta["row_count"] == "1"

    # Verify that symbol_filter drop was recorded
    drop_events = [c for c in metrics.counters if c[0] == "frames_dropped_total"]
    assert any(evt[2].get("reason") == "symbol_filter" for evt in drop_events)


def test_missing_sequence_goes_to_dlq():
    """Test that frames without sequence field go to DLQ."""
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    class DLQStub:
        def __init__(self):
            self.records: List[Mapping[str, Any]] = []
        def write(self, payload: Mapping[str, Any]) -> None:
            self.records.append(payload)

    dlq = DLQStub()

    # Create frame without sequence (vendor_seq will be missing)
    bad_frame = make_price_change_frame(SAMPLE_ASSET_ID, "0.52", "100", "BUY", seq=None)
    good_frame = make_price_change_frame(SAMPLE_ASSET_ID, "0.53", "50", "SELL", seq=2)

    frames = [bad_frame, good_frame]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],
        frame_map=FRAME_MAP,
        chunker_rows=1,
    )
    connector._dlq = dlq

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Only 1 good record should be stored
    assert len(storage.blobs) == 1

    # Bad frame should be in DLQ (timestamp conversion fails -> bad_type)
    assert len(dlq.records) == 1
    assert dlq.records[0]["reason"] == "bad_type"


def test_empty_price_changes_array_dropped():
    """Test that frames with empty price_changes array are dropped."""
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    class MetricsStub:
        def __init__(self):
            self.counters: List[tuple[str, int, Mapping[str, Any]]] = []
        def incr(self, name: str, value: int = 1, tags: Optional[Mapping[str, Any]] = None) -> None:
            self.counters.append((name, value, tags or {}))

    metrics = MetricsStub()

    bad_frame = {
        "event_type": "price_change",
        "price_changes": [],  # Empty array
        "sequence": 1,
        "cursor": 1
    }
    good_frame = make_price_change_frame(SAMPLE_ASSET_ID, "0.52", "100", "BUY", seq=2)

    frames = [bad_frame, good_frame]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],
        frame_map=FRAME_MAP,
        chunker_rows=1,
    )
    connector._metrics = metrics

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Only 1 good record should be stored
    assert len(storage.blobs) == 1

    # Verify that empty array was dropped
    drop_events = [c for c in metrics.counters if c[0] == "frames_dropped_total"]
    assert any(evt[2].get("reason") == "missing_field" for evt in drop_events)


def test_bad_price_type_routed_to_dlq():
    """Test that frames with non-numeric price go to DLQ."""
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    class DLQStub:
        def __init__(self):
            self.records: List[Mapping[str, Any]] = []
        def write(self, payload: Mapping[str, Any]) -> None:
            self.records.append(payload)

    dlq = DLQStub()

    bad_frame = make_price_change_frame(SAMPLE_ASSET_ID, "not_a_number", "100", "BUY", seq=1)
    good_frame = make_price_change_frame(SAMPLE_ASSET_ID, "0.53", "50", "SELL", seq=2)

    frames = [bad_frame, good_frame]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],
        frame_map=FRAME_MAP,
        chunker_rows=1,
    )
    connector._dlq = dlq

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Only 1 good record should be stored
    assert len(storage.blobs) == 1

    # Bad frame should be in DLQ
    assert len(dlq.records) >= 1


def test_flush_on_shutdown():
    """Test that partial chunks are flushed when connector shuts down."""
    from data.ingest.connectors.polymarket_ws_connector import PolymarketWSConnector

    frames = [
        make_price_change_frame(SAMPLE_ASSET_ID, "0.52", "100", "BUY", seq=1),
        make_price_change_frame(SAMPLE_ASSET_ID, "0.53", "50", "SELL", seq=2),
    ]

    connector, storage, checkpoint, _ = make_connector(
        sessions=[{"frames": frames}],
        assets=[SAMPLE_ASSET_ID],
        frame_map=FRAME_MAP,
        chunker_rows=10,  # High threshold, won't flush naturally
    )

    run_connector(connector, lambda: len(storage.blobs) == 1)

    # Even though chunker_rows=10, the 2 records should be flushed on shutdown
    assert len(storage.blobs) == 1
    final_uri, (data, meta) = next(iter(storage.blobs.items()))
    assert meta["row_count"] == "2"
