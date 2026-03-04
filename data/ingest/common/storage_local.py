from __future__ import annotations

import json
import os
import secrets
from typing import Optional
from urllib.parse import urlparse


class LocalStorage:
    """Filesystem-backed storage adapter with atomic writes and metadata sidecars."""

    def __init__(self, *, root: str = ""):
        self._root = os.path.abspath(root) if root else ""

    # ------------------------------------------------------------------ helpers

    def _resolve(self, uri: str) -> str:
        if not uri:
            raise ValueError("bad_uri")

        if uri.startswith("file://"):
            parsed = urlparse(uri)
            path = parsed.path
            if not path or not os.path.isabs(path):
                raise ValueError("bad_uri")
            return path

        if os.path.isabs(uri):
            return uri

        if not self._root:
            raise ValueError("bad_uri")

        return os.path.join(self._root, uri.lstrip("/"))

    def _atomic_write(self, path: str, data: bytes) -> None:
        directory = os.path.dirname(path) or "."
        os.makedirs(directory, exist_ok=True)
        tmp_path = f"{path}.tmp.{os.getpid()}.{secrets.token_hex(4)}"
        try:
            with open(tmp_path, "wb") as fh:
                fh.write(data)
            os.replace(tmp_path, path)
        except Exception:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass  # Ignore cleanup failures
            raise

    def _write_metadata(self, path: str, metadata: Optional[dict]) -> None:
        meta_path = f"{path}.meta.json"
        payload = json.dumps(metadata or {}, separators=(",", ":"), sort_keys=True).encode(
            "utf-8"
        )
        self._atomic_write(meta_path, payload)

    def _read_metadata(self, path: str) -> dict:
        meta_path = f"{path}.meta.json"
        if not os.path.exists(meta_path):
            return {}
        with open(meta_path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    # ---------------------------------------------------------------- public API

    def put_bytes(
        self, uri: str, data: bytes, metadata: Optional[dict] = None
    ) -> None:
        path = self._resolve(uri)
        self._atomic_write(path, data)
        self._write_metadata(path, metadata)

    def copy(
        self, src_uri: str, dst_uri: str, metadata: Optional[dict] = None
    ) -> None:
        src_path = self._resolve(src_uri)
        dst_path = self._resolve(dst_uri)
        with open(src_path, "rb") as fh:
            data = fh.read()
        merged_meta = self._read_metadata(src_path)
        if metadata:
            merged_meta.update(metadata)
        self._atomic_write(dst_path, data)
        self._write_metadata(dst_path, merged_meta)

    def delete(self, uri: str) -> None:
        path = self._resolve(uri)
        for target in (path, f"{path}.meta.json"):
            try:
                os.remove(target)
            except FileNotFoundError:
                continue
