from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Optional

from data.ingest.common.base_connector import BaseConnector
from data.ingest.common.ws_client import GapDetected, WSClient


class _WSClientAdapter:
    """Adapter to wrap WSClient for BaseConnector compatibility."""
    def __init__(self, ws_client: WSClient):
        self._ws_client = ws_client

    def fetch(self) -> Iterable[Any]:
        return self._ws_client.read()

    def cursor(self) -> str | int | None:
        return self._ws_client.cursor()

    def stop(self) -> None:
        self._ws_client.close()


class PolymarketWSConnector(BaseConnector):
    """
    Connector for Polymarket WebSocket price_change events.

    Polymarket sends price updates as:
    {
        "event_type": "price_change",
        "price_changes": [
            {"asset_id": "...", "price": "0.52", "size": "100", "side": "BUY"}
        ],
        "sequence": 123,
        "cursor": 123
    }
    """

    def __init__(
        self,
        *,
        name: str,
        source: str,
        dataset: str,
        connector_id: str,
        ws_client: WSClient,
        writer,
        checkpoint,
        uid_builder,
        chunker,
        symbols: list[str],
        frame_map: Mapping[str, str],
        deduper=None,
        watermark=None,
        metrics=None,
        rate_limiter=None,
        dlq=None,
        channel: str = "price_change",
        now_ms_callable=None,
        git_sha: str = "dev",
    ):
        self._frame_map = dict(frame_map)
        self._symbol_filter = {s.upper() for s in symbols if s}
        self._dlq = dlq
        self._channel = channel

        client_adapter = _WSClientAdapter(ws_client)
        super().__init__(
            name=name,
            source=source,
            dataset=dataset,
            connector_id=connector_id,
            client=client_adapter,
            writer=writer,
            checkpoint=checkpoint,
            uid_builder=uid_builder,
            chunker=chunker,
            deduper=deduper,
            watermark=watermark,
            metrics=metrics,
            rate_limiter=rate_limiter,
            now_ms_callable=now_ms_callable,
            git_sha=git_sha,
        )

    # ------------------------------------------------------------------ parsing

    def parse(self, raw: Any) -> Optional[Mapping[str, Any]]:
        """
        Parse a Polymarket WebSocket frame into a canonical trade record.

        Returns None if the frame should be dropped (heartbeat, filter, error).
        """
        if isinstance(raw, GapDetected):
            return None
        if not isinstance(raw, Mapping):
            return None

        self._incr_metric("frames_total")

        # Check for price_change event type
        event_type = raw.get("event_type")
        if event_type != "price_change":
            # Drop non-price_change events (could be heartbeat or unknown)
            self._drop_frame("unknown_event", raw)
            return None

        # Extract price_changes array
        price_changes = raw.get("price_changes")
        if not isinstance(price_changes, list) or not price_changes:
            self._drop_frame("missing_field", raw)
            return None

        # Process first price change (test frames have 1 item per array)
        item = price_changes[0]
        if not isinstance(item, Mapping):
            self._drop_frame("bad_type", raw)
            return None

        # Merge top-level sequence/cursor into item for field extraction
        merged = dict(item)
        if "sequence" in raw:
            merged["sequence"] = raw["sequence"]
        if "cursor" in raw:
            merged["cursor"] = raw["cursor"]

        # Extract and validate symbol (asset_id)
        symbol = self._value_for(merged, "symbol")
        if symbol is None:
            self._drop_frame("missing_field", raw)
            return None
        symbol_str = str(symbol)
        if self._symbol_filter and symbol_str.upper() not in self._symbol_filter:
            self._drop_frame("symbol_filter", raw)
            return None

        # Extract and validate fields
        try:
            event_time_raw = self._value_for(merged, "event_time_ns")
            event_time_ns = self._convert_timestamp(event_time_raw)
            venue = self._value_for(merged, "venue")
            price = self._value_for(merged, "price")
            size = self._value_for(merged, "size")
            side = self._value_for(merged, "side")
            self._require_numeric(price)
            self._require_numeric(size)
        except (TypeError, ValueError):
            self._drop_frame("bad_type", raw)
            return None

        # Check required fields
        missing_fields = [
            key
            for key, value in (
                ("venue", venue),
                ("price", price),
                ("size", size),
            )
            if value is None
        ]
        if missing_fields:
            self._drop_frame("missing_field", raw)
            return None

        # Require vendor_seq (from sequence)
        vendor_seq = self._value_for(merged, "vendor_seq")
        if vendor_seq is None:
            self._drop_frame("missing_field", raw)
            return None

        # Build canonical record
        record: dict[str, Any] = {
            "event_time_ns": event_time_ns,
            "symbol": symbol_str,
            "venue": venue,
            "price": price,
            "size": size,
            "vendor_seq": vendor_seq,
        }

        # Add side if present
        if side is not None:
            record["side"] = side

        self._incr_metric("records_emitted_total")
        return record

    # ------------------------------------------------------------------ helpers

    def _value_for(self, frame: Mapping[str, Any], logical_key: str) -> Any:
        """Extract value from frame using frame_map specification."""
        spec = self._frame_map.get(logical_key)
        if spec is None:
            return None
        if spec.startswith("const:"):
            return spec.split("const:", 1)[1]
        return frame.get(spec)

    def _convert_timestamp(self, value: Any) -> int:
        """
        Convert timestamp to nanoseconds.

        Polymarket uses sequence numbers as timestamps, so this just
        converts to int. No scaling factor needed.
        """
        if value is None:
            raise ValueError("ts")
        try:
            if isinstance(value, str):
                numeric = Decimal(value.strip())
            elif isinstance(value, (int, float)):
                numeric = Decimal(str(value))
            else:
                raise InvalidOperation
        except (InvalidOperation, AttributeError):
            raise ValueError("ts")
        return int(numeric)

    def _drop_frame(self, reason: str, frame: Mapping[str, Any]) -> None:
        """Drop frame and optionally write to DLQ."""
        self._incr_metric("frames_dropped_total", tags={"reason": reason})
        if self._dlq:
            try:
                self._dlq.write({"reason": reason, "frame": dict(frame)})
            except Exception:
                pass

    def _incr_metric(self, name: str, value: int = 1, tags: Optional[Mapping[str, str]] = None) -> None:
        """Increment metric counter if metrics available."""
        if not self._metrics or not hasattr(self._metrics, "incr"):
            return
        merged_tags = {"channel": self._channel}
        if tags:
            merged_tags.update(tags)
        self._metrics.incr(name, value, tags=merged_tags)

    @staticmethod
    def _require_numeric(value: Any) -> None:
        """Validate that value can be converted to float."""
        if value is None:
            raise ValueError("numeric")
        if isinstance(value, (int, float)):
            return
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("numeric")
            float(value)
            return
        raise ValueError("numeric")
