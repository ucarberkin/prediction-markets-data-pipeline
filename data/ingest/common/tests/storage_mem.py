from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Tuple


class MemStorage:
    """
    Simple in-memory blob storage adapter for tests. Mimics the interface needed by
    Writer/DLQ (put_bytes, copy, delete) and tracks operation history.
    """

    def __init__(self) -> None:
        self.blobs: Dict[str, Tuple[bytes, Mapping[str, str]]] = {}
        self.history: List[tuple] = []

    def put_bytes(self, uri: str, data: bytes, metadata: Optional[Mapping[str, str]] = None) -> None:
        self.history.append(("put_bytes", uri))
        self.blobs[uri] = (bytes(data), dict(metadata or {}))

    def copy(
        self,
        src_uri: str,
        dst_uri: str,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.history.append(("copy", src_uri, dst_uri))
        data, meta = self.blobs[src_uri]
        merged = dict(meta)
        if metadata:
            merged.update(metadata)
        self.blobs[dst_uri] = (data, merged)

    def delete(self, uri: str) -> None:
        self.history.append(("delete", uri))
        self.blobs.pop(uri, None)


__all__ = ["MemStorage"]

