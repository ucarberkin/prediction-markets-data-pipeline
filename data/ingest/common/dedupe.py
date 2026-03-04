from __future__ import annotations

import math
from collections import OrderedDict
import hashlib
from typing import Optional, Union


class DedupeError(RuntimeError):
    """Raised when UID inputs or configuration are invalid."""


def _require_positive(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise DedupeError("invalid_config")
    return value


class Dedupe:
    """
    Two-tier deduplicator: an exact LRU window plus a Bloom filter for memory-efficient
    detection of recent UIDs. False positives from the Bloom never drop records because
    the exact LRU set determines duplicates.
    """

    def __init__(
        self,
        window_size: int = 1_000_000,
        bloom_bits_per_key: int = 10,
        bloom_hashes: Optional[int] = None,
    ):
        self._window_size = _require_positive(window_size, "window_size")
        self._bits_per_key = _require_positive(
            bloom_bits_per_key, "bloom_bits_per_key"
        )
        self._bloom_bits = self._window_size * self._bits_per_key
        self._bloom_bytes = (self._bloom_bits + 7) // 8
        self._bloom = bytearray(self._bloom_bytes)

        if bloom_hashes is not None:
            self._bloom_k = _require_positive(bloom_hashes, "bloom_hashes")
        else:
            optimal = self._bits_per_key * math.log(2)
            self._bloom_k = max(1, int(round(optimal)))

        self._lru: OrderedDict[bytes, None] = OrderedDict()
        self._inserted = 0
        self._duplicates = 0

    def seen(self, uid: Union[bytes, str]) -> bool:
        """Return True if duplicate, else False and insert."""
        uid_bytes = self._coerce_uid(uid)

        if uid_bytes in self._lru:
            self._duplicates += 1
            return True

        self._bloom_check_and_set(uid_bytes)
        self._insert_lru(uid_bytes)
        self._inserted += 1
        return False

    def reset(self) -> None:
        """Clear Bloom and LRU state."""
        self._lru.clear()
        self._bloom = bytearray(self._bloom_bytes)
        self._inserted = 0
        self._duplicates = 0

    def stats(self) -> dict:
        """Return counters and estimated Bloom false-positive rate."""
        inserted = self._inserted
        duplicates = self._duplicates
        lru_size = len(self._lru)
        m = self._bloom_bits
        k = self._bloom_k

        if inserted == 0 or m == 0:
            fp_rate = 0.0
        else:
            fp_rate = (1 - math.exp(-k * inserted / m)) ** k

        return {
            "inserted": inserted,
            "duplicates": duplicates,
            "lru_size": lru_size,
            "bloom_fp_rate_est": max(0.0, min(1.0, fp_rate)),
        }

    # ---------------------------- internal helpers ----------------------------

    def _coerce_uid(self, uid: Union[bytes, str]) -> bytes:
        if isinstance(uid, bytes):
            if len(uid) != 32:
                raise DedupeError("invalid_uid")
            return uid
        if isinstance(uid, str):
            if len(uid) != 64:
                raise DedupeError("invalid_uid")
            try:
                return bytes.fromhex(uid)
            except ValueError as exc:
                raise DedupeError("invalid_uid") from exc
        raise DedupeError("invalid_uid")

    def _insert_lru(self, uid: bytes) -> None:
        self._lru[uid] = None
        if len(self._lru) > self._window_size:
            self._lru.popitem(last=False)

    def _hash_pair(self, data: bytes) -> tuple[int, int]:
        digest = hashlib.blake2b(data, digest_size=16).digest()
        h1 = int.from_bytes(digest[:8], "big")
        h2 = int.from_bytes(digest[8:], "big") or 1
        return h1, h2

    def _bloom_positions(self, data: bytes) -> list[int]:
        h1, h2 = self._hash_pair(data)
        m = self._bloom_bits
        return [((h1 + i * h2) % m) for i in range(self._bloom_k)]

    def _bloom_check_and_set(self, data: bytes) -> bool:
        maybe_present = True
        for pos in self._bloom_positions(data):
            byte_index = pos >> 3
            bit_mask = 1 << (pos & 7)
            if not (self._bloom[byte_index] & bit_mask):
                maybe_present = False
                self._bloom[byte_index] |= bit_mask
        return maybe_present
