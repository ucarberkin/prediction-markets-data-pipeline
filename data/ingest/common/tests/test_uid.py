from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pytest

from data.ingest.common.uid import (
    UIDError,
    _canon_symbol,
    build_uid,
    build_uid_hex,
)


def make_record(**overrides):
    base = {
        "source": "coinbase",
        "dataset": "trades",
        "event_time_ns": 1715107200123456789,
        "symbol": "BTC-USD",
        "venue": "coinbase",
        "price": "61234.12",
        "size": "0.005",
        "vendor_trade_id": "abc123",
    }
    base.update(overrides)
    return base


def test_build_uid_hex_deterministic():
    record = make_record()
    uid1 = build_uid_hex(record)
    uid2 = build_uid_hex(make_record())

    assert uid1 == uid2
    assert len(uid1) == 64
    assert isinstance(bytes.fromhex(uid1), bytes)


def test_revision_change_mutates_uid():
    record_a = make_record(revision_id=1)
    record_b = make_record(revision_id=2)

    assert build_uid_hex(record_a) != build_uid_hex(record_b)


def test_vendor_trade_id_preferred_over_seq():
    record = make_record(vendor_trade_id="trade-1", vendor_seq=42)
    baseline = build_uid_hex(record)

    record["vendor_seq"] = 99
    assert build_uid_hex(record) == baseline

    record["vendor_trade_id"] = "trade-2"
    assert build_uid_hex(record) != baseline


def test_price_normalization_equivalence():
    str_price = make_record(price="61234.1200")
    dec_price = make_record(price=Decimal("61234.12"))
    float_price = make_record(price=61234.12)

    expected = build_uid_hex(str_price)
    assert build_uid_hex(dec_price) == expected
    assert build_uid_hex(float_price) == expected


def test_symbol_canonicalization_is_stable():
    canonical = build_uid_hex(make_record(symbol="BTC-USD"))
    messy = build_uid_hex(make_record(symbol=" btc-usd  "))
    assert canonical == messy


def test_pipe_encoding_prevents_collisions():
    encoded_symbol = _canon_symbol("foo|bar")
    assert encoded_symbol == "FOO%7CBAR"

    record_with_pipe = make_record(symbol="foo|bar")
    record_already_encoded = make_record(symbol="foo%7cbar")
    assert build_uid_hex(record_with_pipe) == build_uid_hex(record_already_encoded)


def test_missing_vendor_identifier_raises():
    record = make_record()
    record.pop("vendor_trade_id")
    with pytest.raises(UIDError, match="missing:vendor_id"):
        build_uid(record)


def test_negative_event_time_rejected():
    record = make_record(event_time_ns=-1)
    with pytest.raises(UIDError, match="invalid:event_time_ns"):
        build_uid(record)


def test_precision_guard_on_price():
    record = make_record(price="0.123456789123")
    with pytest.raises(UIDError, match="precision:price"):
        build_uid(record)


def test_invalid_character_in_symbol():
    record = make_record(symbol="ABC\u0001DEF")
    with pytest.raises(UIDError, match="invalidchar:symbol"):
        build_uid(record)


def test_vendor_trade_id_boolean_emits_warning(caplog):
    """Test that boolean vendor_trade_id emits warning but doesn't fail."""
    import logging

    record = make_record(vendor_trade_id=False, vendor_seq=12345)

    with caplog.at_level(logging.WARNING):
        uid = build_uid_hex(record)

    assert uid is not None
    assert "vendor_trade_id received boolean" in caplog.text
    assert "treating as None" in caplog.text


def test_boolean_vendor_trade_id_falls_back_to_seq():
    """Test that False vendor_trade_id uses vendor_seq fallback."""
    record_bool = make_record(vendor_trade_id=False, vendor_seq=12345)
    record_none = make_record(vendor_seq=12345)
    record_none.pop("vendor_trade_id")

    uid_bool = build_uid_hex(record_bool)
    uid_none = build_uid_hex(record_none)

    assert uid_bool == uid_none
