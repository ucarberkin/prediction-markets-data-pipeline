from __future__ import annotations

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.metrics import LabelKey, Metrics, MetricsError


def test_counters_increment_and_reasons():
    m = Metrics()
    labels: LabelKey = ("KALSHI", "TRADES", "CONN1")
    m.inc("ingest_rows_total", labels=labels, value=10)
    m.inc("ingest_errors_total", labels=labels, reason="parse")
    m.inc("ingest_errors_total", labels=labels, reason="parse")
    m.inc("ingest_errors_total", labels=labels, reason="writer")

    snap = m.snapshot()
    assert snap["ingest_rows_total"][labels]["value"] == 10
    errors = snap["ingest_errors_total"][labels]
    assert errors["value"] == 3
    assert errors["reasons"]["parse"] == 2
    assert errors["reasons"]["writer"] == 1


def test_gauge_set_overwrites_previous_value():
    m = Metrics()
    labels: LabelKey = ("SRC", "DS", "CONN")
    m.set("ingest_event_lag_ms", 1500, labels=labels)
    m.set("ingest_event_lag_ms", 1200, labels=labels)
    snap = m.snapshot()
    assert snap["ingest_event_lag_ms"][labels]["value"] == 1200


def test_histogram_observe_populates_buckets():
    m = Metrics(buckets_flush_seconds=(0.1, 0.5, 1.0))
    labels: LabelKey = ("SRC", "DS", "CONN")
    m.observe("ingest_flush_seconds", 0.3, labels=labels)
    m.observe("ingest_flush_seconds", 0.8, labels=labels)
    snap = m.snapshot()
    hist = snap["ingest_flush_seconds"][labels]
    assert hist["buckets"] == {0.1: 0, 0.5: 1, 1.0: 2, "+Inf": 2}
    assert hist["count"] == 2
    assert abs(hist["sum"] - 1.1) < 1e-9


def test_unknown_metric_rejected():
    m = Metrics()
    with pytest.raises(MetricsError):
        m.inc("not_a_metric")


def test_label_validation():
    m = Metrics()
    with pytest.raises(MetricsError):
        m.inc("ingest_rows_total", labels=("BAD SPACE", "DS", "CONN"))


def test_disabled_mode_noops():
    m = Metrics(enable=False)
    m.inc("ingest_rows_total")
    m.set("ingest_event_lag_ms", 123)
    m.observe("ingest_flush_seconds", 0.1)
    assert m.snapshot() == {}


def test_reason_sanitization():
    m = Metrics()
    m.inc("ingest_dlq_rows_total", reason="bad/type🚫")
    snap = m.snapshot()
    reasons = snap["ingest_dlq_rows_total"][("", "", "")]["reasons"]
    assert "other" in reasons


# ======================== Compatibility Layer Tests ========================


def test_incr_alias_works():
    """Test that incr() is an alias for inc() - used by external metrics libs."""
    m = Metrics()
    labels: LabelKey = ("SRC", "DS", "CONN")
    m.incr("ingest_rows_total", labels=labels, value=5)
    snap = m.snapshot()
    assert snap["ingest_rows_total"][labels]["value"] == 5


def test_gauge_alias_works():
    """Test that gauge() is an alias for set() - used by external metrics libs."""
    m = Metrics()
    labels: LabelKey = ("SRC", "DS", "CONN")
    m.gauge("ingest_event_lag_ms", 999, labels=labels)
    snap = m.snapshot()
    assert snap["ingest_event_lag_ms"][labels]["value"] == 999


def test_histogram_alias_works():
    """Test that histogram() is an alias for observe() - used by external metrics libs."""
    m = Metrics(buckets_flush_seconds=(0.1, 0.5, 1.0))
    labels: LabelKey = ("SRC", "DS", "CONN")
    m.histogram("ingest_flush_seconds", 0.4, labels=labels)
    snap = m.snapshot()
    hist = snap["ingest_flush_seconds"][labels]
    assert hist["count"] == 1
    assert hist["sum"] == 0.4


def test_tags_parameter_converted_to_labels():
    """Test that tags=dict gets converted to labels=tuple for compatibility."""
    m = Metrics()
    # Call with tags dict like external metrics libs do
    m.incr("ingest_errors_total", 1, tags={"class": "parse"})
    snap = m.snapshot()
    # Should be stored under labels tuple derived from tags
    # Expected: tags dict converted to 3-tuple, with "class" value as first element
    labels = ("PARSE", "", "")
    assert snap["ingest_errors_total"][labels]["value"] == 1


def test_tags_with_dataset():
    """Test tags parameter with dataset key."""
    m = Metrics()
    m.incr("ingest_flush_rows", 100, tags={"dataset": "trades"})
    snap = m.snapshot()
    labels = ("TRADES", "", "")
    assert snap["ingest_flush_rows"][labels]["value"] == 100


def test_tags_precedence_over_labels():
    """Test that if both tags and labels provided, tags takes precedence."""
    m = Metrics()
    labels: LabelKey = ("OLD", "OLD", "OLD")
    m.incr("ingest_rows_total", 5, labels=labels, tags={"dataset": "new"})
    snap = m.snapshot()
    # tags should win
    assert ("NEW", "", "") in snap["ingest_rows_total"]
    assert ("OLD", "OLD", "OLD") not in snap["ingest_rows_total"]


def test_metric_name_normalization_dots_to_underscores():
    """Test that metric names with dots get normalized to underscores."""
    m = Metrics()
    # base_connector uses dots, but metrics.py expects underscores
    m.incr("ingest.errors_total", 3)
    snap = m.snapshot()
    # Should be stored as underscores
    assert "ingest_errors_total" in snap
    assert snap["ingest_errors_total"][("", "", "")]["value"] == 3


def test_metric_name_normalization_with_suffix():
    """Test metric name normalization handles missing suffixes."""
    m = Metrics()
    # base_connector calls "ingest.heartbeat_ms" but metrics.py has "ingest_heartbeat"
    m.gauge("ingest.heartbeat_ms", 12345)
    snap = m.snapshot()
    # Should normalize and strip _ms suffix if needed
    assert "ingest_heartbeat" in snap


def test_histogram_frame_size_buckets():
    """Test that frame_size_bytes histogram gets appropriate buckets."""
    # This tests the bug fix - frame_size should have byte-appropriate buckets
    m = Metrics(buckets_frame_size_bytes=(256, 1024, 4096, 16384))
    m.observe("ingest_frame_size_bytes", 2048)
    snap = m.snapshot()
    hist = snap["ingest_frame_size_bytes"][("", "", "")]
    assert 256 in hist["buckets"]
    assert 1024 in hist["buckets"]
    assert 4096 in hist["buckets"]
    assert hist["buckets"][4096] == 1  # 2048 <= 4096
    assert hist["buckets"][1024] == 0  # 2048 > 1024


def test_compatibility_with_base_connector_pattern():
    """Integration test simulating base_connector.py usage pattern."""
    m = Metrics()

    # Simulate base_connector._record_error (line 263)
    m.incr("ingest.errors_total", 1, tags={"class": "parse"})

    # Simulate base_connector._emit_heartbeat (line 270)
    m.gauge("ingest.heartbeat_ms", 1234567890)

    # Simulate base_connector._record_flush_metrics (line 285)
    m.histogram("ingest.flush_seconds", 0.75, tags={"dataset": "trades"})
    m.gauge("ingest.event_lag_ms", 150, tags={"dataset": "trades"})
    m.incr("ingest.flush_rows", 5000, tags={"dataset": "trades"})

    snap = m.snapshot()

    # Verify all metrics were recorded
    assert "ingest_errors_total" in snap
    assert "ingest_heartbeat" in snap
    assert "ingest_flush_seconds" in snap
    assert "ingest_event_lag_ms" in snap
    assert "ingest_flush_rows" in snap


def test_empty_tags_dict():
    """Test that empty tags dict uses default labels."""
    m = Metrics()
    m.incr("ingest_rows_total", 1, tags={})
    snap = m.snapshot()
    assert ("", "", "") in snap["ingest_rows_total"]


def test_incr_positional_args():
    """Test incr() with positional args like base_connector uses."""
    m = Metrics()
    # base_connector calls: incr(name, value, tags=...)
    m.incr("ingest_errors_total", 1, tags={"class": "writer"})
    snap = m.snapshot()
    assert snap["ingest_errors_total"][("WRITER", "", "")]["value"] == 1
