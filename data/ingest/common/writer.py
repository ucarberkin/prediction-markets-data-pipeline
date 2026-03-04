from __future__ import annotations

import datetime as _dt
import gzip
import hashlib
import io
import json
import secrets
from typing import Any, Callable, Iterable, Mapping, Optional, Tuple


class WriterError(RuntimeError):
    """Raised for serialization or storage failures during flush."""


class Writer:
    def __init__(
        self,
        storage: Any,
        lake_uri: str,
        source: str,
        dataset: str,
        schema_ver: Optional[str] = None,
        connector_ver: Optional[str] = None,
        partitioner: Optional[Callable[[int], str]] = None,
    ):
        self._storage = storage
        self._lake_uri = lake_uri.rstrip("/")
        self._source = source
        self._dataset = dataset
        self._schema_ver = schema_ver
        self._connector_ver = connector_ver
        self._partitioner = partitioner
        self._auto_seq = 0

    def flush(
        self,
        records: Iterable[Mapping[str, Any]],
        meta_in: Mapping[str, Any],
        part_seq: Optional[str] = None,
    ) -> Tuple[str, dict]:
        """Serialize → write temp → publish final → delete temp."""
        record_list = list(records)
        row_count_expected = _require_int_meta(meta_in, "row_count")

        if not record_list or row_count_expected == 0:
            raise WriterError("empty_chunk")

        if len(record_list) != row_count_expected:
            raise WriterError("row_count_mismatch")

        min_event_time_ns = _require_int_meta(meta_in, "min_event_time_ns")
        max_event_time_ns = _require_int_meta(meta_in, "max_event_time_ns")

        payload_bytes, payload_sha256 = _serialize_jsonl_gzip(record_list)
        payload_size = len(payload_bytes)

        dt_str, hour_str = _dt_hour_from_ns(max_event_time_ns)
        seq = part_seq or self._next_seq()
        partition_path = ""
        if self._partitioner:
            partition_path = self._partitioner(max_event_time_ns) or ""
            if partition_path and not partition_path.endswith("/"):
                partition_path += "/"

        base_path = (
            f"{self._lake_uri}/raw/{self._source}/{self._dataset}/"
            f"dt={dt_str}/hour={hour_str}/"
        )
        final_uri = f"{base_path}{partition_path}part-{max_event_time_ns}-{seq}.json.gz"

        rand_suffix = secrets.token_hex(4)
        temp_uri = (
            f"{base_path}{partition_path}_tmp/part-{max_event_time_ns}-{seq}-{rand_suffix}.json.gz"
        )

        object_metadata = {
            "row_count": str(row_count_expected),
            "min_event_time_ns": str(min_event_time_ns),
            "max_event_time_ns": str(max_event_time_ns),
            "payload_sha256": payload_sha256,
            "schema_ver": self._schema_ver or "",
            "connector_ver": self._connector_ver or "",
        }

        temp_written = False
        try:
            self._storage.put_bytes(temp_uri, payload_bytes, metadata=object_metadata)
            temp_written = True
            self._storage.copy(temp_uri, final_uri, metadata=object_metadata)
        except Exception as exc:  # pragma: no cover - defensive
            raise WriterError(f"storage:{exc}") from exc
        finally:
            if temp_written:
                try:
                    self._storage.delete(temp_uri)
                except Exception as exc:  # pragma: no cover - defensive
                    raise WriterError(f"storage:{exc}") from exc

        meta_out = dict(meta_in)
        meta_out.update(
            {
                "row_count_written": row_count_expected,
                "payload_sha256": payload_sha256,
                "payload_bytes": payload_size,
                "min_event_time_ns": min_event_time_ns,
                "max_event_time_ns": max_event_time_ns,
                "part_seq": seq,
            }
        )
        if self._schema_ver:
            meta_out["schema_ver"] = self._schema_ver
        if self._connector_ver:
            meta_out["connector_ver"] = self._connector_ver

        return final_uri, meta_out

    def _next_seq(self) -> str:
        self._auto_seq += 1
        return f"{self._auto_seq:06d}"

    @property
    def schema_ver(self) -> Optional[str]:
        return self._schema_ver

    @property
    def connector_ver(self) -> Optional[str]:
        return self._connector_ver


def _require_int_meta(meta: Mapping[str, Any], key: str) -> int:
    try:
        value = meta[key]
    except KeyError as exc:  # pragma: no cover - defensive
        raise WriterError(f"missing_meta:{key}") from exc
    if isinstance(value, bool) or not isinstance(value, int):
        raise WriterError(f"invalid_meta:{key}")
    return value


def _dt_hour_from_ns(ns: int) -> Tuple[str, str]:
    seconds = ns / 1_000_000_000
    dt = _dt.datetime.fromtimestamp(seconds, tz=_dt.timezone.utc)
    return dt.strftime("%Y-%m-%d"), dt.strftime("%H")


def _serialize_jsonl_gzip(records: Iterable[Mapping[str, Any]]) -> Tuple[bytes, str]:
    buffer = io.BytesIO()
    sha256 = hashlib.sha256()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as gz:
        for record in records:
            line = json.dumps(
                record, ensure_ascii=False, separators=(",", ":"), sort_keys=True
            )
            raw = (line + "\n").encode("utf-8")
            sha256.update(raw)
            gz.write(raw)
    return buffer.getvalue(), sha256.hexdigest()
