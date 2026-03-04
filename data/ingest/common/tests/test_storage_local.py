from __future__ import annotations

import json
import os
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data.ingest.common.storage_local import LocalStorage


def _read(path: Path) -> bytes:
    with path.open("rb") as fh:
        return fh.read()


def _read_meta(path: Path) -> dict:
    meta_path = Path(f"{path}.meta.json")
    with meta_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def test_put_and_sidecar(tmp_path: Path) -> None:
    storage = LocalStorage(root=str(tmp_path))
    storage.put_bytes("objects/foo.bin", b"hello", metadata={"row_count": 3})

    target = tmp_path / "objects" / "foo.bin"
    assert target.exists()
    assert _read(target) == b"hello"
    assert _read_meta(target) == {"row_count": 3}


def test_atomic_write_no_partial(tmp_path: Path, monkeypatch) -> None:
    storage = LocalStorage(root=str(tmp_path))
    target = tmp_path / "atomic" / "bar.bin"

    calls = {"count": 0}

    def boom(src: str, dst: str) -> None:
        calls["count"] += 1
        raise RuntimeError("boom")

    monkeypatch.setattr("data.ingest.common.storage_local.os.replace", boom)

    try:
        storage.put_bytes("atomic/bar.bin", b"data")
    except RuntimeError:
        pass

    assert not target.exists()
    assert calls["count"] == 1


def test_copy_merges_metadata(tmp_path: Path) -> None:
    storage = LocalStorage(root=str(tmp_path))
    src = tmp_path / "src.bin"
    dst = tmp_path / "dst.bin"

    storage.put_bytes(str(src), b"alpha", metadata={"a": "1"})
    storage.copy(str(src), str(dst), metadata={"b": "2"})

    assert _read(dst) == b"alpha"
    assert _read_meta(dst) == {"a": "1", "b": "2"}


def test_delete_idempotent(tmp_path: Path) -> None:
    storage = LocalStorage(root=str(tmp_path))
    storage.delete("nonexistent.bin")
    storage.delete("nonexistent.bin")


def test_file_uri_and_absolute(tmp_path: Path) -> None:
    abspath = tmp_path / "abs.bin"
    storage = LocalStorage()
    storage.put_bytes(str(abspath), b"x")
    assert _read(abspath) == b"x"

    storage.put_bytes(f"file://{abspath}", b"y")
    assert _read(abspath) == b"y"


def test_cleanup_failure_preserves_original_exception(tmp_path: Path, monkeypatch) -> None:
    """Test that if both replace() and remove() fail, original exception is raised."""
    storage = LocalStorage(root=str(tmp_path))
    target = tmp_path / "fail.bin"

    original_replace = os.replace
    original_remove = os.remove

    def failing_replace(src: str, dst: str) -> None:
        raise RuntimeError("replace_failed")

    def failing_remove(path: str) -> None:
        raise RuntimeError("remove_failed")

    monkeypatch.setattr("data.ingest.common.storage_local.os.replace", failing_replace)
    monkeypatch.setattr("data.ingest.common.storage_local.os.remove", failing_remove)

    try:
        storage.put_bytes("fail.bin", b"data")
        assert False, "Should have raised RuntimeError"
    except RuntimeError as e:
        # Should see the original exception from replace(), not from remove()
        assert str(e) == "replace_failed"
