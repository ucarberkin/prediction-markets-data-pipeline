from __future__ import annotations

from typing import Dict, Optional, Tuple
from urllib.parse import urlparse


class S3Storage:
    """Simple S3 adapter implementing the Storage interface."""

    def __init__(self, *, client, default_metadata: Optional[Dict[str, str]] = None):
        self._client = client
        self._default_metadata = dict(default_metadata or {})

    # ------------------------------------------------------------------ helpers

    def _parse(self, uri: str) -> Tuple[str, str]:
        parsed = urlparse(uri)
        if parsed.scheme != "s3" or not parsed.netloc or not parsed.path:
            raise ValueError("bad_uri")
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        if not key:
            raise ValueError("bad_uri")
        return bucket, key

    def _merge_metadata(
        self,
        extra: Optional[Dict[str, str]],
        base: Optional[Dict[str, str]] = None,
    ) -> Dict[str, str]:
        merged: Dict[str, str] = {}
        merged.update(self._default_metadata)
        if base:
            merged.update(base)
        if extra:
            merged.update(extra)
        return {k: str(v) for k, v in merged.items()}

    # ---------------------------------------------------------------- public API

    def put_bytes(
        self, uri: str, data: bytes, metadata: Optional[Dict[str, str]] = None
    ) -> None:
        bucket, key = self._parse(uri)
        md = self._merge_metadata(metadata)
        kwargs = {
            "Bucket": bucket,
            "Key": key,
            "Body": data,
        }
        if md:
            kwargs["Metadata"] = md
        self._client.put_object(**kwargs)

    def copy(
        self,
        src_uri: str,
        dst_uri: str,
        metadata: Optional[Dict[str, str]] = None,
    ) -> None:
        src_bucket, src_key = self._parse(src_uri)
        dst_bucket, dst_key = self._parse(dst_uri)
        head = self._client.head_object(Bucket=src_bucket, Key=src_key)
        src_meta = head.get("Metadata") or {}
        merged_meta = self._merge_metadata(metadata, base=src_meta)
        copy_source = {"Bucket": src_bucket, "Key": src_key}
        kwargs = {
            "CopySource": copy_source,
            "Bucket": dst_bucket,
            "Key": dst_key,
            "MetadataDirective": "REPLACE",
        }
        if merged_meta:
            kwargs["Metadata"] = merged_meta
        self._client.copy_object(**kwargs)

    def delete(self, uri: str) -> None:
        bucket, key = self._parse(uri)
        self._client.delete_object(Bucket=bucket, Key=key)
