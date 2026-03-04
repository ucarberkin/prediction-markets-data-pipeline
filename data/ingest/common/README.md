# Common Ingest Layer

`data/ingest/common` contains all shared ingestion components.  
These modules implement reliable, idempotent, fault-tolerant data ingestion so that
each vendor integration only needs to define connection details and a `parse()` function.

The goal is that new data sources can be added without re-implementing ingest logic.

---

## Pipeline Overview

Every inbound message from a vendor moves through the following pipeline:

```

(raw vendor frame)
↓
ws_client.py        → stable stream (reconnect, ping/pong, idle/timeout handling)
↓
base_connector.py   → ingestion loop (parse → uid → dedupe → chunk → flush → checkpoint)
↓
parse() (vendor-specific)
↓
uid.py              → deterministic identity for each record
↓
dedupe.py           → drop duplicates (especially after reconnect/resume)
↓
chunker.py          → buffer records into flush-sized batches
↓
writer.py + storage → atomic write of raw data to the data lake
↓
checkpoint.py       → record ingestion progress for safe resume

```

If a frame is malformed, missing required fields, or cannot be parsed:

```

(raw frame) → dlq.py → stored for later inspection (never silently dropped)

```

If the feed lags behind real time:

```

watermark.py → metrics.py → external monitoring detects stale data

```

If a vendor applies rate limits:

```

rate_limiter.py → safe pacing of subscribe/resume/REST calls

```

---

## Module Responsibilities

| Module | Responsibility | Notes |
|-------|----------------|-------|
| `uid.py` | Compute a stable SHA-256 identity from canonicalized record fields | Enables safe replay and deduplication |
| `chunker.py` | Accumulate records until row/byte/time thresholds are reached | Controls memory and write frequency |
| `writer.py` | Write buffered records to the lake with atomic moves and deterministic file layout | Does not know or care about the storage backend |
| `checkpoint.py` | Persist last ingested event boundary (e.g., max event_time_ns) | Allows resume without data loss or duplication |
| `base_connector.py` | Standard ingestion loop wiring all components together | Vendor connectors subclass this and only implement parse + subscribe behavior |
| `ws_client.py` | Reliable websocket client (reconnect, heartbeats, idle timeout, backoff) | Uses injected transport for testability |
| `dedupe.py` | Drop records that have already been ingested | Ensures idempotent writes |
| `watermark.py` | Track event-time freshness of incoming data | Used for lag monitoring and alerting |
| `metrics.py` | Count rows, errors, reconnects, lag, flush durations | In-memory; can be exported externally |
| `dlq.py` | Capture malformed/unparseable records safely | Prevents silent data loss |
| `rate_limiter.py` | Token bucket and pacing for subscribe/resume/REST calls | Prevents vendor throttling and bans |
| `storage_mem.py` | In-memory storage backend for testing | No filesystem or cloud access required |
| `storage_local.py` | Atomic file writes on local filesystem | Used for development and CI |
| `storage_s3.py` | S3 object storage adapter, metadata aware | Used in production deployments |

---

## Storage Layout (Writer Output)

Writer produces compressed JSON-lines (`.json.gz`) in the following layout:

```

raw/{source}/{dataset}/dt=YYYY-MM-DD/hour=HH/[optional partitions]/part-{max_event_time_ns}-{seq}.json.gz

```

This layout ensures:
- Time-partitioned files
- Append-only behavior
- Easy querying in DuckDB, Spark, ClickHouse, etc.

---

## Design Principles

- **Idempotent**: Replaying the same vendor messages will not duplicate data.
- **Deterministic**: Same input → same UID → same partitioning → same output.
- **Storage-agnostic**: Writer works with any backend implementing `put_bytes`, `copy`, `delete`.
- **Connection-agnostic**: `ws_client` operates on an injected transport; no direct network assumptions.
- **Testable**: All time and I/O are injectable. No sleeps, no global state.
- **Minimal vendor code**: Vendor connectors should only define:
  - How to subscribe / authenticate
  - How to convert vendor frames into internal record format in `parse()`

---

## Cursor Handling

`ws_client` automatically extracts cursors from `cursor`, `token`, or `sequence` fields.

For vendors with non-standard cursor fields (e.g., `signature`, `tx_hash`), pass a `cursor_extractor` function to `BaseConnector`:

```python
cursor_extractor=lambda msg: msg.get("signature")
```

Extraction errors are ignored; if no cursor is available at flush time, checkpoint fails.

---

## Adding a New Vendor

To integrate a new streaming data source:

1. Create a connector that subclasses `BaseConnector`.
2. Implement `parse(raw_frame)` to return standardized records:
```

{
"event_time_ns": int,
"symbol": str,
"venue": str,
"price": decimal/str/float (will be normalized),
"size": decimal/str/float,
"vendor_trade_id" or "vendor_seq": str/int
}

```
3. Provide subscribe/resume logic (for websockets) or fetch loop (for REST).
4. **(Optional) Handle custom cursor extraction** if the vendor doesn't use standard `cursor`, `token`, or `sequence` fields:
   - Pass `cursor_extractor` to `BaseConnector.__init__`
   - Provide a function that extracts the cursor from raw messages
   - Examples:
     ```python
     # Simple field extraction
     cursor_extractor=lambda msg: msg.get("signature")

     # Composite cursor
     cursor_extractor=lambda msg: f"{msg['block']}-{msg['tx_index']}" if "block" in msg else None
     ```
5. Everything else (dedupe, write, checkpoint, DLQ, backpressure, metrics) is automatic.

---

This is the ingestion foundation.  
Everything above this layer (vendor plugins, config loader, orchestration) remains thin and simple.

```

common = stable ingestion engine
plugins = vendor-specific decoding and API calls
runner   = how connectors are started from config

```
