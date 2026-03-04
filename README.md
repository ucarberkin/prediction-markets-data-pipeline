# prediction-markets-data-pipeline

A modular, production-oriented WebSocket data ingestion framework for prediction market platforms. The different modules cover deduplication, checkpointing, dead-letter queuing, and atomic writes, making data collection safe to restart and replay, also allowing extensions to new vendors with minimal code.

Currently supports [Kalshi](https://kalshi.com) and [Polymarket](https://polymarket.com).

## Architecture

Every message flows through a standardized pipeline:

```
WebSocket stream
    → ws_client       (reconnect, backoff, heartbeat)
    → base_connector  (orchestration loop)
    → parse()         (vendor-specific field mapping)
    → uid             (deterministic SHA-256 record identity)
    → dedupe          (LRU cache + Bloom filter)
    → chunker         (buffer until row/byte/time threshold)
    → writer          (gzip JSONL, atomic tmp→final write)
    → checkpoint      (persist resume cursor)
```

Malformed frames are routed to a dead-letter queue (`dlq`) partitioned by failure reason. Metrics, watermark tracking, and rate limiting run as sidecars throughout.

## Key design decisions

- **Idempotent by default:** deterministic UIDs mean replaying the same vendor stream produces no duplicates
- **Fail-safe checkpointing:** the resume cursor is only written after a successful flush, so restarts never lose data or double-write
- **Vendor code is minimal:** adding a new platform only requires implementing `parse()` and providing a subscribe message; everything else is automatic
- **Storage-agnostic:** ships with local filesystem and S3 backends; any backend implementing `put_bytes / copy / delete` works

## Project structure

```
prediction-markets-data-pipeline/
├── common/                  # Core pipeline library
│   ├── base_connector.py    # Orchestration engine
│   ├── ws_client.py         # Resilient WebSocket client
│   ├── uid.py               # Deterministic record identity
│   ├── dedupe.py            # Duplicate detection
│   ├── chunker.py           # Record buffering
│   ├── writer.py            # Atomic storage writes
│   ├── checkpoint.py        # Resume cursor persistence
│   ├── dlq.py               # Dead-letter queue
│   ├── metrics.py           # In-memory counters/gauges
│   ├── watermark.py         # Event-time freshness tracking
│   ├── rate_limiter.py      # Token bucket pacer
│   ├── storage_local.py     # Local filesystem backend
│   ├── storage_s3.py        # S3 backend
│   └── tests/
├── connectors/              # Vendor implementations
│   ├── kalshi_ws_connector.py
│   ├── polymarket_ws_connector.py
│   └── tests/
└── configs/                 # Vendor-specific field mappings (YAML)
    └── Kalshi/
```

## Setup

Requires Python 3.11+. Install [uv](https://docs.astral.sh/uv/getting-started/installation/) first, then:

```
# Base install (no runtime dependencies — stdlib only)
uv sync

# With test runner
uv sync --extra dev

# With S3 support
uv sync --extra s3
```

## Running tests

```
uv run pytest
```

## Adding a new vendor

1. Subclass `BaseConnector` and implement `parse(raw_msg)` — return a dict with `event_time_ns`, `symbol`, `venue`, `price`, `size`, and a vendor ID field
2. Provide a subscribe message and wrap `WSClient` for the connection
3. Optionally add a YAML config under `configs/` for field mappings

Everything else (deduplication, buffering, atomic writes, checkpointing, DLQ routing, metrics) is handled automatically by the base class.
