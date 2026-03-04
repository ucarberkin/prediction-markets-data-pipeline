# Kalshi WebSocket Connector

This package provides a production-ready connector that streams Kalshi WebSocket feeds into the common ingest pipeline. It composes the shared `WSClient`, `BaseConnector`, `Chunker`, `Writer`, `Checkpoint`, and UID utilities to ensure exactly-once-at-rest ingestion with deterministic file layout.

## Components

- `ws_client.WSClient`: maintains the resilient WebSocket session with ping/pong, bounded backoff, idle detection, and resume cursors. No real sockets in tests; inject a transport.
- `KalshiWSConnector`: adapts the decoded frames into the house record shape, filters markets, validates required fields, and delegates lifecycle management to `BaseConnector`.
- Common modules (`uid`, `chunker`, `writer`, `checkpoint`) handle determinism, buffering, publishing, and resume persistence.

## Configuration

```python
connector = KalshiWSConnector(
    name="kalshi.trades",
    source="KALSHI",
    dataset="TRADES",
    connector_id="kalshi.trades.ws",
    ws_client=WSClient(
        url="wss://trading.kalshi.com/ws",
        headers={"Authorization": f"Bearer {token}"},
        subscribe_msg=lambda: {
            "op": "subscribe",
            "channel": "trades",
            "symbols": symbols,
        },
        resume_fn=lambda cursor: {"op": "resume", "cursor": cursor},
        transport=my_transport,  # prod transport implementation
    ),
    writer=writer_instance,
    checkpoint=checkpoint_instance,
    uid_builder=build_uid,
    chunker=chunker_instance,
    symbols=["YES.NO", "BTC-USD"],
    frame_map={
        "event_time_ns": "t",            # vendor timestamp field
        "symbol": "s",
        "venue": "const:KALSHI",
        "price": "p",
        "size": "q",
        "vendor_trade_id": "trade_id",   # or use vendor_seq
        "vendor_seq": "seq",
    },
    ts_scale="ms",  # convert milliseconds → nanoseconds
    metrics=metrics_sink,
    dlq=dlq_writer,
)
connector.run_forever()
```

### Frame map

`frame_map` is the stable contract between vendor JSON and the house schema:

| Key               | Value example       | Notes                                               |
|-------------------|---------------------|-----------------------------------------------------|
| `event_time_ns`   | `"t"`               | Timestamp field; scaled via `ts_scale`.             |
| `symbol`          | `"s"`               | Used for symbol filters; compared in uppercase.     |
| `venue`           | `"const:KALSHI"`    | Use `const:` prefix for literals.                   |
| `price`           | `"p"`               | Numeric or numeric string accepted.                 |
| `size`            | `"q"`               | Numeric or numeric string.                          |
| `vendor_trade_id` | `"trade_id"`        | Optional if `vendor_seq` is mapped.                 |
| `vendor_seq`      | `"seq"`             | Optional fallback identifier.                       |

### Filters & validation

- `symbols`: empty → accept all; non-empty → drop anything not in the list (case-insensitive). Dropped frames increment `frames_dropped_total{reason="symbol_filter"}` and optionally go to DLQ.
- Heartbeats (`type` in `{"heartbeat","ping","pong"}`) are ignored with `reason="heartbeat"`.
- Missing or non-numeric fields are routed to DLQ and counted under `reason="missing_field"` / `"bad_type"`.

## Testing

Integration coverage lives in `data/ingest/connectors/tests/test_kalshi_ws_connector.py`. Tests build a fake WS transport, MemStorage writer, MemKV checkpoint, and run the connector in a background thread. Scenarios include:

- Happy-path flush and checkpoint with millisecond timestamps.
- Symbol filtering, heartbeat drops, and timestamp scaling.
- DLQ routing for missing IDs and non-numeric fields.
- Resume cursor emission and shutdown flush.
- Auth failures bubbling up via `WSProtocolError("auth")`.

Run the full suite:

```bash
pytest data/ingest/common/tests data/ingest/connectors/tests/test_kalshi_ws_connector.py
```

## Operational notes

- Keep `frame_map` and `subscribe/resume` payloads in config so field changes don’t require code edits.
- Inject production implementations for storage, checkpoint, metrics, DLQ, and the WS transport; the connector itself remains stateless besides the checkpoint cursor.
- Always redact `Authorization` headers in logs/events; the connector never logs auth secrets.
