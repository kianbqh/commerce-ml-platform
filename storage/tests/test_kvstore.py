"""Parity and durability tests for the LSM-backed online feature store.
Run from the repo root:  PYTHONPATH=recsys:storage python -m pytest -q storage/tests
(needs storage/lsmkv built: make -C storage lsm)"""
import numpy as np
import pytest

from kvstore import PairHistoryStore, find_lib

pytestmark = pytest.mark.skipif(find_lib() is None, reason="build the engine first: make -C storage lsm")
features = pytest.importorskip("recsys.features", reason="run with PYTHONPATH=recsys:storage")


class FakeDataset:
    """The slice of recsys.data.Dataset that Context / make_features read, filled with synthetic arrays."""

    def __init__(self, n_users=300, n_items=500, pairs_per_user=40, seed=0):
        rng = np.random.default_rng(seed)
        self.n_users, self.n_items = n_users, n_items
        self.item_aisle = rng.integers(0, 12, n_items).astype(np.int32)
        self.item_department = rng.integers(0, 5, n_items).astype(np.int32)
        keys = np.unique(np.concatenate([u * n_items + rng.choice(n_items, pairs_per_user, replace=False)
                                         for u in range(n_users)])).astype(np.int64)
        cnt = rng.integers(1, 30, len(keys)).astype(np.float32)
        self.arrays = {
            "aisles": np.arange(12, dtype=np.int32), "departments": np.arange(5, dtype=np.int32),
            "item_prior": rng.random((n_items, 3)).astype(np.float32),
            "test_user_history": np.column_stack([rng.integers(3, 40, n_users), rng.integers(10, 400, n_users),
                                                  rng.integers(5, 100, n_users),
                                                  rng.integers(3, 40, n_users)]).astype(np.float32),
            "test_affinity": rng.random((n_users, 17)).astype(np.float32),
            "test_pair_keys": keys,
            "test_pair_values": np.column_stack([cnt, rng.integers(1, 40, len(keys)),
                                                 np.minimum(cnt, rng.integers(0, 30, len(keys)))]).astype(np.float32),
        }

    def array(self, name):
        return self.arrays[name]


@pytest.fixture(scope="module")
def ds():
    return FakeDataset()


@pytest.fixture()
def store(tmp_path, ds):
    # tiny memtable so the data spans memtable + several SSTable levels
    with PairHistoryStore(tmp_path / "db", memtable_bytes=64 * 1024) as s:
        s.bulk_load(ds.arrays["test_pair_keys"], ds.arrays["test_pair_values"])
        yield s


def test_pair_history_matches_searchsorted_baseline(ds, store):
    ctx = features.Context(ds, "test")
    rng = np.random.default_rng(1)
    users = rng.integers(0, ds.n_users, 5000)
    items = rng.integers(0, ds.n_items, 5000)  # mostly misses, some hits
    want = ctx.pair_history(users, items)
    got = store.pair_history(users, items, ds.n_items)
    assert (want.any(axis=1)).sum() > 100  # the draw really contains hits
    np.testing.assert_array_equal(got, want)


def test_make_features_identical_with_kv_context(ds, store):
    from kvstore.context import KVContext

    base, kv = features.Context(ds, "test"), KVContext(ds, "test", store)
    rng = np.random.default_rng(2)
    uids = rng.integers(0, ds.n_users, 16)
    k = 100
    cand = np.stack([rng.choice(ds.n_items, k, replace=False) for _ in uids])
    scores = rng.random((len(uids), k)).astype(np.float32)
    np.testing.assert_array_equal(features.make_features(uids, cand, scores, base),
                                  features.make_features(uids, cand, scores, kv))


def test_survives_reopen_and_compaction(tmp_path, ds):
    path = tmp_path / "db"
    keys, vals = ds.arrays["test_pair_keys"], ds.arrays["test_pair_values"]
    with PairHistoryStore(path, memtable_bytes=64 * 1024) as s:
        s.put_many(keys[:100], vals[:100])  # left in memtable/WAL only: no flush
    with PairHistoryStore(path, memtable_bytes=64 * 1024) as s:
        got, found = s.get_many(keys[:100])
        assert found.all()
        np.testing.assert_array_equal(got, vals[:100])
        s.bulk_load(keys, vals, compact=True)
        got, found = s.get_many(keys)
        assert found.all()
        np.testing.assert_array_equal(got, vals)
        assert sum(s.stats()["files_per_level"]) > 0


def test_online_update_overwrites(store, ds):
    key = ds.arrays["test_pair_keys"][:1]
    store.put_many(key, np.array([[99.0, 98.0, 97.0]], dtype=np.float32))
    got, found = store.get_many(key)
    assert found[0] and list(got[0]) == [99.0, 98.0, 97.0]


def test_rejects_bad_value_shape(store):
    with pytest.raises(ValueError):
        store.put_many(np.array([1, 2]), np.zeros((2, 5), dtype=np.float32))
