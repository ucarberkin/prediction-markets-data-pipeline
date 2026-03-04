from __future__ import annotations

from decimal import Decimal, InvalidOperation
from hashlib import sha256
import logging
from typing import Any, Mapping

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = (
    "source",
    "dataset",
    "event_time_ns",
    "symbol",
    "venue",
    "price",
    "size",
)

_PIPE = "|"
_PIPE_ENCODED = "%7C"
_MAX_DECIMAL_PLACES = 9


class UIDError(ValueError):
    """Raised for UID canonicalization errors."""


def build_uid(record: Mapping[str, Any]) -> bytes:
    """
    Build a deterministic 32-byte UID for a raw record.

    Raises:
        UIDError: If the record is missing required fields or fails canonicalization.
    """
    if not isinstance(record, Mapping):
        raise UIDError("invalid:record")

    for field in REQUIRED_FIELDS:
        if field not in record:
            raise UIDError(f"missing:{field}")

    source = _canon_source(record["source"])
    dataset = _canon_dataset(record["dataset"])
    event_time_ns = _canon_int_ns(record["event_time_ns"])
    symbol = _canon_symbol(record["symbol"])
    venue = _canon_venue(record["venue"])
    price_str = _canon_decimal_price(record["price"])
    size_str = _canon_decimal_size(record["size"])
    vendor_id = _vendor_id_component(record)
    revision_id = _canon_revision_id(record.get("revision_id"))

    parts = [
        source,
        dataset,
        str(event_time_ns),
        symbol,
        venue,
        price_str,
        size_str,
        vendor_id,
        revision_id,
    ]
    payload = _concat(parts)
    return sha256(payload).digest()


def build_uid_hex(record: Mapping[str, Any]) -> str:
    """Return the UID as a 64-character lowercase hex string."""
    return build_uid(record).hex()


def _canon_source(value: Any) -> str:
    return _canon_entity_field("source", value)


def _canon_dataset(value: Any) -> str:
    return _canon_entity_field("dataset", value)


def _canon_symbol(value: Any) -> str:
    return _canon_entity_field("symbol", value)


def _canon_venue(value: Any) -> str:
    return _canon_entity_field("venue", value)


def _canon_entity_field(field: str, value: Any) -> str:
    if not isinstance(value, str):
        raise UIDError(f"invalid:{field}")
    collapsed = " ".join(value.strip().split())
    if not collapsed:
        raise UIDError(f"invalid:{field}")
    upper = collapsed.upper()
    sanitized = upper.replace(_PIPE, _PIPE_ENCODED)
    _validate_ascii(field, sanitized)
    return sanitized


def _canon_int_ns(value: Any) -> int:
    if isinstance(value, bool):
        raise UIDError("invalid:event_time_ns")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise UIDError("invalid:event_time_ns")
        try:
            result = int(stripped)
        except ValueError as exc:  # pragma: no cover - defensive
            raise UIDError("invalid:event_time_ns") from exc
    else:
        raise UIDError("invalid:event_time_ns")

    if result <= 0:
        raise UIDError("invalid:event_time_ns")
    return result


def _canon_decimal_price(value: Any) -> str:
    return _canon_decimal("price", value)


def _canon_decimal_size(value: Any) -> str:
    return _canon_decimal("size", value)


def _canon_decimal(field: str, value: Any) -> str:
    decimal_value = _to_decimal(field, value)
    if decimal_value == 0:
        return "0"

    text = format(decimal_value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    if not text:
        text = "0"

    if "." in text:
        decimals = len(text.split(".", 1)[1])
    else:
        decimals = 0

    if decimals > _MAX_DECIMAL_PLACES:
        raise UIDError(f"precision:{field}")

    return text


def _to_decimal(field: str, value: Any) -> Decimal:
    if isinstance(value, bool):
        raise UIDError(f"invalid:{field}")
    candidate: str
    if isinstance(value, Decimal):
        candidate = str(value)
    elif isinstance(value, str):
        candidate = value.strip()
        if not candidate:
            raise UIDError(f"invalid:{field}")
    else:
        candidate = str(value)

    try:
        decimal_value = Decimal(candidate)
    except (InvalidOperation, ValueError) as exc:
        raise UIDError(f"invalid:{field}") from exc

    if not decimal_value.is_finite():
        raise UIDError(f"invalid:{field}")
    return decimal_value


def _vendor_id_component(record: Mapping[str, Any]) -> str:
    trade_id = record.get("vendor_trade_id")
    seq = record.get("vendor_seq")

    trade_component = _canon_vendor_trade_id(trade_id)
    if trade_component is not None:
        return trade_component

    seq_component = _canon_vendor_seq(seq)
    if seq_component is not None:
        return seq_component

    raise UIDError("missing:vendor_id")


def _canon_vendor_trade_id(value: Any) -> str | None:
    if value is None:
        return None

    if isinstance(value, bool):
        logger.warning(
            "vendor_trade_id received boolean value=%s, treating as None. "
            "This may indicate a data parsing bug. "
            "Record will use vendor_seq as fallback if available.",
            value
        )
        return None

    text = str(value).strip()
    if not text:
        return None
    sanitized = text.replace(_PIPE, _PIPE_ENCODED)
    _validate_ascii("vendor_trade_id", sanitized)
    return sanitized


def _canon_vendor_seq(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise UIDError("invalid:vendor_seq")
    if isinstance(value, int):
        text = str(value)
        _validate_ascii("vendor_seq", text)
        return text
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise UIDError("invalid:vendor_seq")
        sanitized = stripped.replace(_PIPE, _PIPE_ENCODED)
        _validate_ascii("vendor_seq", sanitized)
        return sanitized
    raise UIDError("invalid:vendor_seq")


def _canon_revision_id(value: Any) -> str:
    if value is None:
        return ""

    if isinstance(value, bool):
        logger.warning(
            "revision_id received boolean value=%s, treating as empty string. "
            "This may indicate a data parsing bug.",
            value
        )
        return ""

    text = str(value).strip()
    if not text:
        return ""
    sanitized = text.replace(_PIPE, _PIPE_ENCODED)
    _validate_ascii("revision_id", sanitized)
    return sanitized


def _concat(parts: list[str]) -> bytes:
    return _PIPE.join(parts).encode("utf-8")


def _validate_ascii(field: str, value: str) -> None:
    for char in value:
        code = ord(char)
        if code < 32 or code > 126:
            raise UIDError(f"invalidchar:{field}")
