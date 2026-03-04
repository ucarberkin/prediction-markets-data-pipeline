# Common Ingest Utilities

## UID builder (`data/ingest/common/uid.py`)

Use `build_uid`/`build_uid_hex` to derive a deterministic 32-byte identity for each raw vendor record so downstream dedupe/replay logic can safely re-ingest the same payload without duplication.

### Required input contract
- Provide a `Mapping[str, Any]` with: `source`, `dataset`, `event_time_ns`, `symbol`, `venue`, `price`, `size`, plus either `vendor_trade_id` or `vendor_seq`.
- Optional `revision_id` causes the UID to change whenever the vendor revises a record (leave unset for first publication).

### Canonicalization highlights
- `source/dataset/symbol/venue` → stripped, internal whitespace collapsed, uppercased, ASCII-only. Literal `|` is percent-encoded to prevent collisions with the field separator.
- `event_time_ns` must be a positive integer (UTC nanoseconds). String inputs are supported if they parse cleanly.
- `price` and `size` are parsed via `Decimal(str(x))` to avoid float drift, normalized to ≤9 fractional digits, then rendered with `format(d, "f")`.
- Vendor ID prefers `vendor_trade_id` when non-empty; otherwise `vendor_seq` (also ASCII-only, with `|` encoded). Missing both raises `UIDError("missing:vendor_id")`.

### Hash layout
The concatenated payload is:

```
SOURCE|DATASET|EVENT_TIME_NS|SYMBOL|VENUE|PRICE|SIZE|VENDOR_ID|REVISION_ID
```

Every component is UTF-8 encoded, joined once, and hashed with SHA-256. The binary digest is returned by `build_uid`, while `build_uid_hex` exposes the lowercase hex string (64 chars).

### Example

```python
from data.ingest.common.uid import build_uid_hex

record = {
    "source": "coinbase",
    "dataset": "trades",
    "event_time_ns": 1715107200123456789,
    "symbol": " btc-usd ",
    "venue": "Coinbase",
    "price": "61234.1200",
    "size": 0.005,
    "vendor_trade_id": "abc123",
    "revision_id": 2,
}

uid_hex = build_uid_hex(record)
print(uid_hex)  # -> deterministic 64-char string for this record
```

Replaying the same canonical record (even across machines) will always produce the same UID. Any change to the canonicalized fields or `revision_id` produces a different hash, ensuring idempotent writes and straightforward dedupe.

## Dedupe (`data/ingest/common/dedupe.py`)

`Dedupe` is a lightweight duplicate filter that keeps the current process from re-writing the same UID repeatedly when a vendor replays frames or a websocket reconnect echoes payloads. It combines:

- An exact FIFO LRU cache (capacity = `window_size`) holding the most recent UIDs with zero false positives.
- A Bloom filter sized via `bloom_bits_per_key` (default 10) to flag likely duplicates outside the exact window. Bloom hits **never** drop records; they just avoid extra work because the LRU provides the authoritative decision.

Configuration rejects non-positive sizes and accepts either 32-byte digests or 64-char hex strings as UID inputs. Typical usage:

```python
from data.ingest.common.dedupe import Dedupe, DedupeError

dedupe = Dedupe(window_size=1_000_000, bloom_bits_per_key=10)

uid_bytes = uid_builder(record)  # -> 32-byte digest
if dedupe.seen(uid_bytes):
    metrics.incr("frames_dropped_total", tags={"reason": "duplicate"})
    continue  # skip redundant record
```

Call `dedupe.reset()` at chunk flush boundaries if you only need per-file dedupe, or let it grow until memory is a concern (≈ `window_size * 32 bytes` + Bloom bits). `stats()` exposes counters for observability:

```python
snapshot = dedupe.stats()
# {'inserted': 1234, 'duplicates': 56, 'lru_size': 500_000, 'bloom_fp_rate_est': 0.008}
```

Implementation details:

- Hashing uses Blake2b-derived double hashing so Bloom indexes are deterministic and cross-platform.
- LRU ordering is purely insertion-based and never depends on wall-clock time.
- Invalid UID types/lengths raise `DedupeError("invalid_uid")`; misconfiguration raises `DedupeError("invalid_config")`.

## Watermark (`data/ingest/common/watermark.py`)

`Watermark` tracks event-time freshness via an exponential moving average (EWMA) and exposes three helpers:

- `watermark_ns()` → monotone lower bound of recent event times once `min_samples` have been ingested (0 until then).
- `lag_ms(now_ms)` → wall-clock delay between the watermark and the current time.
- `late(event_time_ns)` → True when an event trails the watermark by more than `late_threshold_ms`.

Create one instance per connector and feed it after parsing (before chunking):

```python
from data.ingest.common.watermark import Watermark

wm = Watermark(
    half_life_s=10.0,
    min_samples=3,
    late_threshold_ms=5_000,
    outlier_max_delay_s=3600.0,
    outlier_max_future_s=5.0,
)

wm.update(record["event_time_ns"])
if wm.late(record["event_time_ns"]):
    metrics.incr("frames_late_total")

lag = wm.lag_ms(now_ms=int(time.time() * 1000))
metrics.gauge("connector.lag_ms", lag)
```

The internal EWMA resists small regressions and clamps extreme jumps using the optional outlier guards (drop records older than `watermark - outlier_max_delay_s`, cap future samples to `last_event + outlier_max_future_s`). `reset()` clears state (useful on restart), and `stats()` reports `{samples, ewma_ns, watermark_ns, last_event_ns, late_threshold_ns}` for diagnostics. Invalid configuration or event times raise `WatermarkError`.

## Metrics (`data/ingest/common/metrics.py`)

`Metrics` exposes a minimal in-memory sink for counters, gauges, and histograms with fixed label schema `(source, dataset, connector)` so connectors can emit health signals without pulling extra dependencies. Supported names are enumerated inside the module (e.g., `ingest_rows_total`, `ingest_errors_total`, `ingest_flush_seconds`, `ingest_event_lag_ms`, etc.) to keep cardinality bounded. Each call is O(1) dictionary work and optional: pass `enable=False` to stub it out.

Usage:

```python
from data.ingest.common.metrics import Metrics

metrics = Metrics(default_labels=("KALSHI", "TRADES", "kalshi.ws"))

metrics.inc("ingest_rows_total", value=row_count)
metrics.inc("ingest_errors_total", reason="parse")
metrics.set("ingest_event_lag_ms", watermark.lag_ms(now_ms))
metrics.observe("ingest_flush_seconds", flush_seconds)

snap = metrics.snapshot()  # plain dict for tests or /metrics JSON
```

Rules of thumb:

- `labels` must match `[A-Z0-9_.-]{0,32}` per slot; unknown metric names raise `MetricsError("unknown_metric:<name>")`.
- Counters are monotone and support a sanitized `reason` sub-counter (`parse`, `writer`, etc.); anything outside `[a-z0-9_.-]{1,32}` maps to `other`.
- Gauges overwrite the prior value, histograms accumulate into preset bucket lists (configurable via constructor) plus a `+Inf` bucket and track `{count,sum}`.
- `snapshot()` returns a pure-Python structure (no Prometheus exposition) that downstream code can serialize or assert in unit tests.

## Rate Limiter (`data/ingest/common/rate_limiter.py`)

`TokenBucket` + `Pacer` provide deterministic throttling so connectors respect vendor quotas without adding sleeps inside the class. Buckets start full (`tokens=burst`) and refill at `rate_per_sec`; `leak_to(max_per_sec)` optionally clamps the effective rate. `Pacer` wraps a bucket with a minimum spacing window and surfaces precise delays so the caller can `sleep(delay)` before recording the operation.

```python
from data.ingest.common.rate_limiter import TokenBucket, Pacer

bucket = TokenBucket(rate_per_sec=5, burst=10, clock=time.monotonic)
bucket.leak_to(3)  # optional smoothing
pacer = Pacer(bucket, min_interval_s=0.2)

delay = pacer.next_delay_s()
if delay > 0:
    time.sleep(delay)
pacer.record()  # raises RateLimitError if called too early
```

- `TokenBucket.allow(tokens)` returns `True` when the request fits within the burst budget; `when(tokens)` returns the earliest epoch when it will succeed.
- `Pacer.next_delay_s(tokens)` computes `max( bucket.when(tokens) - now, min_interval_s - (now - last_emit) )`, never negative.
- Always call `record(tokens)` after waiting; it consumes tokens and updates pacing state (raising `RateLimitError("early_record")` if you skipped the delay).
- `stats()` exposes the instantaneous bucket state (`tokens`, `burst`, `rate`, `now`) for logging/metrics.

A common pattern inside `BaseConnector` is to keep separate pacers for control-plane (subscribe/resume/auth) and data-plane (REST polling) operations and inject the runner’s `sleep` so the limiter itself remains pure.

## Storage Adapters (`storage_local.py`, `storage_s3.py`)

The Storage interface used by `writer.py`/`dlq.py` has two reference implementations:

- `LocalStorage` provides atomic filesystem writes for dev/CI. URIs accept `file:///abs/path` or bare paths (prepended with the optional `root`). Each object lands on disk plus a JSON sidecar (`<file>.meta.json`) containing metadata. Writes use a temp file + `os.replace` to avoid partial output.
- `S3Storage` wraps a boto3-style client for production buckets. It parses `s3://bucket/key` URIs, issues `put_object`/`copy`/`delete_object`, and merges default + per-call metadata (all coerced to strings) while preserving source metadata on copy.

```python
from data.ingest.common.storage_local import LocalStorage
from data.ingest.common.storage_s3 import S3Storage
import boto3

dev_storage = LocalStorage(root="/tmp/lake")
prod_storage = S3Storage(client=boto3.client("s3"), default_metadata={"env": "prod"})

dev_storage.put_bytes("raw/COINBASE/file.bin", b"payload", metadata={"row_count": 100})
prod_storage.put_bytes("s3://lake/raw/COINBASE/file.bin", b"payload", metadata={"row_count": 100})
```

`LocalStorage.copy()` reads the source file/metadata, merges overrides, and atomically publishes the destination (plus meta). `S3Storage.copy()` performs a `head_object` to fetch source metadata, merges overrides, and issues a server-side `copy` with `MetadataDirective="REPLACE"`. Both adapters treat deletes as idempotent and surface client exceptions so `Writer` can wrap them in `WriterError("storage:...")`.

## Chunker (`data/ingest/common/chunker.py`)

Use `Chunker` inside ingestion loops to accumulate parsed records until any flush trigger fires. It keeps per-buffer metadata (row/byte counts, min/max event time, open/close timestamps) that writers and monitoring rely on.

### Configuration
- `max_rows`, `max_bytes`, `max_seconds` are required positive integers. A flush is recommended once any threshold is met.
- Inject a custom `clock()` for deterministic tests; defaults to `time.time`.

### Hot path

```python
from data.ingest.common.chunker import Chunker

chunker = Chunker(max_rows=10_000, max_bytes=4_000_000, max_seconds=30)
meta = chunker.append(record)  # returns snapshot: counts + min/max event_time_ns
if chunker.should_flush():
    records, flush_meta = chunker.drain()
    writer.write_tmp({"records": records, "meta": flush_meta})
```

- `append` requires each record to carry `event_time_ns:int`; invalid payloads raise `ChunkerError`.
- `_estimate_bytes` is a deterministic size heuristic (no JSON serialization) so byte triggers stay stable across hosts.
- `drain` returns FIFO records and a metadata dict containing `row_count`, `byte_count`, `min_event_time_ns`, `max_event_time_ns`, `opened_at_s`, `closed_at_s`. State resets immediately afterward.
- `stats()` mirrors the metadata without mutating state, handy for periodic gauges.
- `age_seconds()` exposes wall-clock age since the first append, zeroing out once the buffer drains.

## Writer (`data/ingest/common/writer.py`)

The `Writer` takes the buffered records plus chunk metadata and materializes a deterministic `raw/{source}/{dataset}` object (line-delimited JSON, gzipped) under the configured lake URI. It writes to a `_tmp` key first, then atomically publishes to the final object path and deletes the temp.

### Usage

```python
from data.ingest.common.writer import Writer

writer = Writer(storage, lake_uri="s3://lake", source="COINBASE", dataset="TRADES")
records, chunk_meta = chunker.drain()
final_uri, meta_out = writer.flush(records, chunk_meta)
```

- `storage` implements `put_bytes`, `copy`, `delete`.
- `flush` enforces non-empty buffers and matching `row_count`.
- File layout: `{lake_uri}/raw/{source}/{dataset}/dt=YYYY-MM-DD/hour=HH/[partitioner]/part-{max_event_time_ns}-{part_seq}.json.gz`.
- `part_seq` may be provided explicitly or auto-generated per writer instance (`000001`, `000002`, ...).
- `partitioner` is an optional callable returning path fragments like `venue=XYZ/`.
- Object metadata includes row counts, event-time bounds, `payload_sha256`, and optional `schema_ver` / `connector_ver`.
- Returned `meta_out` echoes the input fields and adds `row_count_written`, `payload_sha256`, `payload_bytes`, and `part_seq` so downstream checkpoints have the published file details.

## Dead Letter Queue (`data/ingest/common/dlq.py`)

`DLQ` quarantines malformed or un-parseable vendor frames so the main ingest loop can continue processing good data. Records are buffered in memory, annotated with diagnostic fields, and flushed as deterministic JSONL.gz objects under a dedicated `raw/_dlq/{dataset}` tree:

```
{lake_uri}/raw/_dlq/{dataset}/dt=YYYY-MM-DD/hour=HH/reason={REASON}/part-{wall_ms}-{seq}.json.gz
```

- Reasons must match `[A-Za-z0-9_.-]{1,64}`; anything else is rewritten to `other`. The dominant reason in the buffer (highest frequency, tie-broken alphabetically) drives the partition path for every record in that batch.
- Each record gains `dlq_reason`, `dlq_ingest_time_ms`, `dlq_dataset`, and optional `dlq_connector_id` / `dlq_source` if provided at init time. Callers typically pass the raw frame or partial parse that failed validation.
- Flush triggers mirror `Chunker`: configurable `max_rows`, `max_bytes` (estimated via a deterministic heuristic), and `max_seconds` since the buffer opened. You can also call `flush()` manually or rely on `close()` to drain idempotently during shutdown.
- Storage interactions write to a `_tmp` path first, then atomically publish and delete the temp object. Failures raise `DLQError("storage:...")` **after** dropping the buffer so callers do not loop on the same payload.
- `stats()` exposes the live counters (`row_count`, `byte_count`, age, first/dominant reason, reason set size capped at 16) without mutating state, which is handy for metrics.

### Usage

```python
from data.ingest.common.dlq import DLQ, DLQError

dlq = DLQ(
    storage,
    lake_uri="s3://lake",
    dataset="TRADES",
    connector_id="coinbase.trades.ws",
    source="COINBASE",
    max_rows=50_000,
    max_bytes=64 * 1024 * 1024,
    max_seconds=60,
)

def handle_bad_frame(raw_frame, reason: str) -> None:
    try:
        dlq.write(raw_frame, reason=reason)
    except DLQError as exc:
        metrics.incr("dlq.storage_errors", tags={"reason": str(exc)})
```

Call `dlq.close()` once during shutdown to flush any residual records. Production storage adapters must implement `put_bytes`, `copy`, and `delete`; tests can rely on `data/ingest/common/tests/storage_mem.py`.

## Checkpoint (`data/ingest/common/checkpoint.py`)

The `Checkpoint` persists the ingest connector’s resume cursor (vendor cursor + event-time watermark) only after a chunk successfully publishes. On restart, you either replay the last chunk or resume exactly after it. Uses the injected KV store’s atomic `put_atomic`.

### Usage

```python
from data.ingest.common.checkpoint import Checkpoint

kv = MemKV()
cp = Checkpoint(kv, key="ingest/COINBASE/TRADES/coinbase.ws")

state = cp.load()
cursor = state["vendor_cursor"] if state else bootstrap_cursor()

# ... after writer.flush succeeds ...
cp.save({
    "version": 1,
    "source": "COINBASE",
    "dataset": "TRADES",
    "connector_id": "coinbase.ws",
    "vendor_cursor": new_cursor,
    "max_event_time_ns": latest_event_ts,
    "last_final_uri": final_uri,
    "schema_ver": "v1",
    "git_sha": GIT_SHA,
    "saved_at_ms": millis_now,
})
```

- Required fields include `vendor_cursor`, `max_event_time_ns`, `last_final_uri`, `schema_ver`, `git_sha`, and metadata such as `saved_at_ms`.
- `validate()` enforces non-empty strings, positive ints, and `version==1`.
- `save()` rejects non-monotone `max_event_time_ns` advances and wraps KV failures with `CheckpointError("store:...")`.
- `load()` returns the most recent JSON document (decoded) or `None` if the key is absent, letting connectors decide whether to bootstrap or resume.

## Base Connector (`data/ingest/common/base_connector.py`)

`BaseConnector` wires the UID builder, chunker, writer, and checkpoint together so vendor-specific subclasses only implement `parse`. The base loop fetches vendor payloads, parses them, annotates with `source/dataset/ingest_time_ms`, computes deterministic UIDs, applies optional dedupe/watermark handling, buffers via `Chunker`, and on flush writes to the lake with `Writer` before atomically advancing the `Checkpoint`.

### Typical subclass

```python
from data.ingest.common import base_connector, chunker, writer, checkpoint, uid

class CoinbaseTradesConnector(base_connector.BaseConnector):
    def __init__(self, client, storage, kv):
        super().__init__(
            name="coinbase.trades",
            source="COINBASE",
            dataset="TRADES",
            connector_id="coinbase.trades.ws",
            client=client,
            writer=writer.Writer(storage, "s3://lake", "COINBASE", "TRADES", schema_ver="v1"),
            checkpoint=checkpoint.Checkpoint(kv, "ingest/COINBASE/TRADES/coinbase.trades.ws"),
            uid_builder=uid.build_uid,
            chunker=chunker.Chunker(10_000, 4_000_000, 30),
        )

    def parse(self, raw_msg):
        # map vendor payload → canonical fields
        return {
            "event_time_ns": raw_msg["event_time_ns"],
            "symbol": raw_msg["symbol"],
            "venue": raw_msg["venue"],
            "price": raw_msg["price"],
            "size": raw_msg["size"],
            "vendor_trade_id": raw_msg["trade_id"],
        }
```

Call `run_forever()` to start the fetch loop; `shutdown()` signals a graceful stop and drains any buffered records. Writer/Checkpoint errors fail closed (no checkpoint advance until a publish succeeds) so replays either reproduce the last chunk or resume exactly after it.

## Kalshi WS Connector (`data/ingest/connectors/kalshi_ws_connector.py`)

`KalshiWSConnector` is the first concrete implementation built on the base + WS client stack. It accepts a configured `WSClient` plus a configurable `frame_map` that describes how vendor JSON fields map onto the house schema (event timestamp, symbol, venue, price, size, vendor IDs). Timestamp scaling (`ts_scale`) handles Kalshi’s varying precisions (`ns`, `ms`, etc.) and symbol filters drop markets you’re not tracking. All error handling stays local: heartbeats, symbol mismatches, missing fields, or bad numeric types increment drop counters and optionally land in a DLQ, while good frames flow through `BaseConnector` for UID generation, chunking, writing, and checkpointing. See `data/ingest/connectors/tests/test_kalshi_ws_connector.py` for an end-to-end fake-transport example.

## WS Client (`data/ingest/common/ws_client.py`)

`WSClient` maintains a resilient vendor WebSocket session (Kalshi, Polymarket, etc.) with bounded retries and no infinite loops. Inject a transport that implements `open/send_json/recv/send_ping/recv_pong/close/status`, plus optional `resume_fn` for cursor-based resubscribe logic. The client:

- Enforces ping/pong heartbeats, idle detection, frame-size limits, and an internal queue cap (drops heartbeats first, then disconnects with `overflow`).
- Emits lifecycle events via `on_event(kind, payload)` for `connected`, `disconnected`, `gap`, and `error` so observability hooks can react.
- Tracks the vendor cursor or sequence number; on reconnect it calls `resume_fn(cursor)` when available, otherwise replays `subscribe_msg`.
- Applies exponential backoff with configurable budgets (`max_connect_failures`, `idle_retries_max`), and raises `WSProtocolError` when those budgets are exhausted (e.g., `"auth"`, `"connect_budget_exhausted"`, `"idle_budget_exhausted"`).
- Guarantees `close()` is final—`read()` exits within `close_grace_s` with no further reconnects.

### Quickstart

```python
from data.ingest.common import ws_client

client = ws_client.WSClient(
    url="wss://vendor.example/stream",
    headers={"Authorization": f"Bearer {token}"},
    subscribe_msg={"op": "subscribe", "markets": ["BTC"]},
    resume_fn=lambda cursor: {"op": "resume", "cursor": cursor},
    transport=my_websocket_transport,
    on_event=lambda kind, payload: metrics.increment(f"ws.{kind}", payload),
)

client.connect()
for frame in client.read():
    if isinstance(frame, ws_client.GapDetected):
        handle_gap(frame.expected, frame.got)
        continue
    process_vendor_frame(frame)
```

- `read()` yields decoded JSON dicts; vendor heartbeats are handled internally so downstream code only sees business frames.
- Gap detection both emits a `GapDetected` object and fires `on_event("gap", ...)` so you can trigger backfills or alerts.
- Tune `ping_interval_s`, `pong_timeout_s`, and `session_idle_timeout_s` per venue; tests inject fake transports, so there are zero real network calls in CI.

See `data/ingest/common/tests/test_ws_client.py` for fake-transport examples that exercise happy-path streaming, gap detection, retries, and error handling without opening a real socket.

## Tests

All ingest utility tests live under `data/ingest/common/tests/`. Run them with:

```bash
pytest data/ingest/common/tests
```

These suites cover UID determinism, chunker trigger semantics, writer serialization/publish flows, checkpoint persistence guarantees, base connector lifecycle behaviors, and the WebSocket client. Keep new helpers colocated here so ingest engineers can run a single target when iterating locally.
