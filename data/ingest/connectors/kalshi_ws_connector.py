from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Optional

from data.ingest.common.base_connector import BaseConnector
from data.ingest.common.ws_client import GapDetected, WSClient


class _WSClientAdapter:
    def __init__(self, ws_client: WSClient):
        self._ws_client = ws_client

    def fetch(self) -> Iterable[Any]:
        return self._ws_client.read()

    def cursor(self) -> str | int | None:
        return self._ws_client.cursor()

    def stop(self) -> None:
        self._ws_client.close()


class KalshiWSConnector(BaseConnector):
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
        ts_scale: str = "ns",
        deduper=None,
        watermark=None,
        metrics=None,
        rate_limiter=None,
        dlq=None,
        channel: str = "trades",
        now_ms_callable=None,
        git_sha: str = "dev",
    ):
        self._frame_map = dict(frame_map)
        self._symbol_filter = {s.upper() for s in symbols if s}
        self._ts_multiplier = self._scale_multiplier(ts_scale)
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
        if isinstance(raw, GapDetected):
            return None
        if not isinstance(raw, Mapping):
            return None

        self._incr_metric("frames_total")

        frame_type = raw.get("type")
        if isinstance(frame_type, str) and frame_type.lower() in {"heartbeat", "ping", "pong"}:
            self._drop_frame("heartbeat", raw)
            return None

        symbol = self._value_for(raw, "symbol")
        if symbol is None:
            self._drop_frame("missing_field", raw)
            return None
        symbol_str = str(symbol)
        if self._symbol_filter and symbol_str.upper() not in self._symbol_filter:
            self._drop_frame("symbol_filter", raw)
            return None

        try:
            event_time_raw = self._value_for(raw, "event_time_ns")
            event_time_ns = self._convert_timestamp(event_time_raw)
            venue = self._value_for(raw, "venue")
            price = self._value_for(raw, "price")
            size = self._value_for(raw, "size")
            self._require_numeric(price)
            self._require_numeric(size)
        except (TypeError, ValueError):
            self._drop_frame("bad_type", raw)
            return None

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

        vendor_trade_id = self._value_for(raw, "vendor_trade_id")
        vendor_seq = self._value_for(raw, "vendor_seq")
        if vendor_trade_id is None and vendor_seq is None:
            self._drop_frame("missing_field", raw)
            return None

        record: dict[str, Any] = {
            "event_time_ns": event_time_ns,
            "symbol": symbol_str,
            "venue": venue,
            "price": price,
            "size": size,
        }
        if vendor_trade_id is not None:
            record["vendor_trade_id"] = vendor_trade_id
        if vendor_seq is not None:
            record["vendor_seq"] = vendor_seq

        self._incr_metric("records_emitted_total")
        return record

    # ------------------------------------------------------------------ helpers

    def _value_for(self, frame: Mapping[str, Any], logical_key: str) -> Any:
        spec = self._frame_map.get(logical_key)
        if spec is None:
            return None
        if spec.startswith("const:"):
            return spec.split("const:", 1)[1]
        return frame.get(spec)

    def _convert_timestamp(self, value: Any) -> int:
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
        return int(numeric * self._ts_multiplier)

    def _drop_frame(self, reason: str, frame: Mapping[str, Any]) -> None:
        self._incr_metric("frames_dropped_total", tags={"reason": reason})
        if self._dlq:
            try:
                self._dlq.write({"reason": reason, "frame": dict(frame)})
            except Exception:
                pass

    def _incr_metric(self, name: str, value: int = 1, tags: Optional[Mapping[str, str]] = None) -> None:
        if not self._metrics or not hasattr(self._metrics, "incr"):
            return
        merged_tags = {"channel": self._channel}
        if tags:
            merged_tags.update(tags)
        self._metrics.incr(name, value, tags=merged_tags)

    @staticmethod
    def _require_numeric(value: Any) -> None:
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

    @staticmethod
    def _scale_multiplier(scale: str) -> int:
        mapping = {
            "ns": 1,
            "us": 1_000,
            "ms": 1_000_000,
            "s": 1_000_000_000,
        }
        if scale not in mapping:
            raise ValueError(f"unsupported ts_scale:{scale}")
        return mapping[scale]
