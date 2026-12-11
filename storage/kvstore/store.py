"""ctypes client for liblsmkv_c.so and the (user, product) purchase-history store.

The recommender's ranker needs, for every candidate product, the user's history with it:
(purchase_count, last_order_number, reorder_count). The offline pipeline exports these as sorted arrays
(`{stage}_pair_keys.npy` = user_idx * n_items + item_idx, `{stage}_pair_values.npy` = float32[n, 3]) and
recsys.features.Context.pair_history() does a searchsorted over them. PairHistoryStore serves the same lookup from the
LSM engine (memtable -> bloom-filtered SSTables), so it can be updated online without rewriting the arrays.
Key = 8-byte big-endian uint64 (byte order == numeric order); value = 3 x float32 little-endian.
"""
from __future__ import annotations

import ctypes
import json
import os
from pathlib import Path

import numpy as np

_HERE = Path(__file__).resolve().parent
VALUE_DIM = 3
KEY_BYTES = 8
VALUE_BYTES = 4 * VALUE_DIM


def find_lib() -> Path | None:
    cands = [os.environ.get("LSMKV_LIB"), _HERE.parent / "lsmkv" / "build" / "liblsmkv_c.so",
             _HERE.parent / "lsmkv" / "build" / "liblsmkv_c.dylib"]
    return next((Path(c) for c in cands if c and Path(c).exists()), None)


_lib = None


def _load():
    global _lib
    if _lib is not None:
        return _lib
    path = find_lib()
    if path is None:
        raise RuntimeError("liblsmkv_c.so not found: run `make -C storage lsm` (or set LSMKV_LIB)")
    lib = ctypes.CDLL(str(path))
    vp, sz, i64 = ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int64
    lib.lsmkv_open.argtypes = [ctypes.c_char_p, ctypes.c_uint64, ctypes.c_int]
    lib.lsmkv_open.restype = vp
    lib.lsmkv_close.argtypes = [vp]
    lib.lsmkv_multiput_fixed.argtypes = [vp, vp, sz, sz, vp, sz]
    lib.lsmkv_multiput_fixed.restype = ctypes.c_int
    lib.lsmkv_multiget_fixed.argtypes = [vp, vp, sz, sz, vp, sz, vp]
    lib.lsmkv_multiget_fixed.restype = i64
    lib.lsmkv_flush.argtypes = [vp]
    lib.lsmkv_compact_all.argtypes = [vp]
    lib.lsmkv_stats_json.argtypes = [vp, ctypes.c_char_p, sz]
    lib.lsmkv_stats_json.restype = sz
    _lib = lib
    return lib


def encode_keys(keys: np.ndarray) -> np.ndarray:
    return np.ascontiguousarray(np.asarray(keys, dtype=">u8")).view(np.uint8).reshape(-1, KEY_BYTES)


class PairHistoryStore:
    def __init__(self, path: str | os.PathLike, memtable_bytes: int = 0, bloom_bits: int = -1):
        self._lib = _load()
        Path(path).mkdir(parents=True, exist_ok=True)
        self._db = self._lib.lsmkv_open(str(path).encode(), memtable_bytes, bloom_bits)
        if not self._db:
            raise RuntimeError(f"could not open lsmkv database at {path}")

    def close(self):
        if self._db:
            self._lib.lsmkv_close(self._db)
            self._db = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def put_many(self, keys: np.ndarray, values: np.ndarray):
        keys = np.asarray(keys)
        values = np.ascontiguousarray(values, dtype="<f4")
        if values.shape != (len(keys), VALUE_DIM):
            raise ValueError(f"values must have shape ({len(keys)}, {VALUE_DIM})")
        kb = encode_keys(keys)
        rc = self._lib.lsmkv_multiput_fixed(self._db, kb.ctypes.data, len(keys), KEY_BYTES, values.ctypes.data,
                                            VALUE_BYTES)
        if rc != 0:
            raise RuntimeError("lsmkv put failed")

    def bulk_load(self, keys: np.ndarray, values: np.ndarray, chunk: int = 1 << 16, compact: bool = False):
        """Load exported arrays (keys ascending). Flushes the memtable at the end; optional full compaction."""
        for s in range(0, len(keys), chunk):
            self.put_many(keys[s:s + chunk], values[s:s + chunk])
        self.flush()
        if compact:
            self._lib.lsmkv_compact_all(self._db)

    def flush(self):
        if self._lib.lsmkv_flush(self._db) != 0:
            raise RuntimeError("lsmkv flush failed")

    def get_many(self, keys: np.ndarray):
        """Returns (values float32[n,3] zero-filled where missing, found bool[n])."""
        kb = encode_keys(keys)
        n = len(kb)
        out = np.empty((n, VALUE_DIM), dtype="<f4")
        found = np.empty(n, dtype=np.uint8)
        self._lib.lsmkv_multiget_fixed(self._db, kb.ctypes.data, n, KEY_BYTES, out.ctypes.data, VALUE_BYTES,
                                       found.ctypes.data)
        return out, found.astype(bool)

    def pair_history(self, users: np.ndarray, items: np.ndarray, n_items: int) -> np.ndarray:
        """Drop-in for recsys.features.Context.pair_history: zeros for pairs the user never bought."""
        keys = users.astype(np.int64) * n_items + items
        return self.get_many(keys)[0].astype(np.float32, copy=False)

    def stats(self) -> dict:
        buf = ctypes.create_string_buffer(2048)
        self._lib.lsmkv_stats_json(self._db, buf, len(buf))
        return json.loads(buf.value.decode())
