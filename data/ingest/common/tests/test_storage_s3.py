from __future__ import annotations

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.storage_s3 import S3Storage


class FakeS3Client:
    def __init__(self):
        self.objects: dict[tuple[str, str], dict] = {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, Metadata=None):
        self.objects[(Bucket, Key)] = {"Body": Body, "Metadata": dict(Metadata or {})}

    def head_object(self, *, Bucket: str, Key: str):
        try:
            obj = self.objects[(Bucket, Key)]
        except KeyError as exc:
            raise exc
        return {"Metadata": dict(obj.get("Metadata", {}))}

    def copy_object(
        self,
        *,
        CopySource,
        Bucket: str,
        Key: str,
        MetadataDirective: str,
        Metadata=None,
    ):
        src_bucket = CopySource["Bucket"]
        src_key = CopySource["Key"]
        obj = self.objects[(src_bucket, src_key)]
        meta = dict(Metadata or obj.get("Metadata", {}))
        self.objects[(Bucket, Key)] = {"Body": obj["Body"], "Metadata": meta}

    def delete_object(self, *, Bucket: str, Key: str):
        self.objects.pop((Bucket, Key), None)


def test_put_stores_bytes_and_metadata_as_strings():
    client = FakeS3Client()
    storage = S3Storage(client=client, default_metadata={"env": "dev"})
    storage.put_bytes("s3://bucket/path/file.bin", b"hello", metadata={"rows": 5})

    obj = client.objects[("bucket", "path/file.bin")]
    assert obj["Body"] == b"hello"
    assert obj["Metadata"] == {"env": "dev", "rows": "5"}


def test_copy_merges_metadata():
    client = FakeS3Client()
    storage = S3Storage(client=client)
    storage.put_bytes("s3://bucket/src.bin", b"src", metadata={"a": 1})
    storage.copy("s3://bucket/src.bin", "s3://bucket/dst.bin", metadata={"b": 2})

    assert client.objects[("bucket", "dst.bin")]["Metadata"] == {"a": "1", "b": "2"}


def test_delete_removes_key():
    client = FakeS3Client()
    storage = S3Storage(client=client)
    storage.put_bytes("s3://bucket/item", b"x")
    storage.delete("s3://bucket/item")
    assert ("bucket", "item") not in client.objects


def test_bad_uri_rejected():
    storage = S3Storage(client=FakeS3Client())
    with pytest.raises(ValueError):
        storage.put_bytes("file://bucket/key", b"x")


def test_copy_missing_source_raises():
    client = FakeS3Client()
    storage = S3Storage(client=client)
    with pytest.raises(KeyError):
        storage.copy("s3://bucket/src", "s3://bucket/dst")
