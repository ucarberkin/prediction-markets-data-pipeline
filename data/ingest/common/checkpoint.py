from __future__ import annotations

import json
from typing import Any, Mapping, Optional


class CheckpointError(RuntimeError):
    """Raised for invalid checkpoint states or KV failures."""


class Checkpoint:
    REQUIRED_FIELDS = (
        "version",
        "source",
        "dataset",
        "connector_id",
        "vendor_cursor",
        "max_event_time_ns",
        "last_final_uri",
        "schema_ver",
        "git_sha",
        "saved_at_ms",
    )

    def __init__(self, store: Any, key: str):
        self._store = store
        self._key = key
        self._current_state: Optional[dict[str, Any]] = None

    def load(self) -> Optional[Mapping[str, Any]]:
        """Return last committed state dict or None if missing/empty."""
        raw = self._store.get(self._key)
        if not raw:
            self._current_state = None
            return None

        try:
            state = json.loads(raw)
        except json.JSONDecodeError as exc:  # pragma: no cover - sanity
            raise CheckpointError(f"invalid_json:{exc}") from exc

        if not isinstance(state, dict):
            raise CheckpointError("invalid:state_type")

        self._current_state = state
        return state

    def save(self, state: Mapping[str, Any]) -> None:
        """Atomically persist the provided checkpoint state."""
        self.validate(state)
        if not self.advance_allowed(state):
            raise CheckpointError("nonmonotone:max_event_time_ns")

        payload = json.dumps(state, separators=(",", ":"), sort_keys=True).encode(
            "utf-8"
        )
        try:
            self._store.put_atomic(self._key, payload)
        except Exception as exc:  # pragma: no cover - defensive
            raise CheckpointError(f"store:{exc}") from exc

        self._current_state = dict(state)

    def validate(self, state: Mapping[str, Any]) -> None:
        """Raise CheckpointError on missing/invalid fields."""
        for field in self.REQUIRED_FIELDS:
            if field not in state:
                raise CheckpointError(f"missing:{field}")

        version = state["version"]
        if version != 1:
            raise CheckpointError("invalid:version")

        for field in ("source", "dataset", "connector_id", "last_final_uri"):
            self._require_non_empty_str(state[field], field)

        vendor_cursor = state["vendor_cursor"]
        if isinstance(vendor_cursor, (str, int)):
            vendor_cursor_str = str(vendor_cursor).strip()
            if not vendor_cursor_str:
                raise CheckpointError("invalid:vendor_cursor")
        else:
            raise CheckpointError("invalid:vendor_cursor")

        for field in ("schema_ver", "git_sha"):
            self._require_non_empty_str(state[field], field)

        for field in ("max_event_time_ns", "saved_at_ms"):
            value = state[field]
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise CheckpointError(f"invalid:{field}")

    def advance_allowed(self, new_state: Mapping[str, Any]) -> bool:
        """True iff new_state.max_event_time_ns >= current.max_event_time_ns."""
        new_max = new_state["max_event_time_ns"]
        if self._current_state is None:
            return True
        return new_max >= self._current_state["max_event_time_ns"]

    @staticmethod
    def _require_non_empty_str(value: Any, field: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise CheckpointError(f"invalid:{field}")
