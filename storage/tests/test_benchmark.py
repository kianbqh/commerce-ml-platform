"""The lookup benchmark's advertised hit/miss mixture must be real."""
import importlib.util
from pathlib import Path

import numpy as np

spec = importlib.util.spec_from_file_location("feature_bench", Path(__file__).parents[1] / "bench/bench_feature_store.py")
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


def test_request_uses_one_users_history_and_exact_mixture():
    keys = np.array([user * 500 + item for user in range(5) for item in range(30)], dtype=np.int64)
    rng = np.random.default_rng(9)
    for _ in range(25):
        user, items = bench.request_items(keys, 500, rng)
        assert len(items) == 100
        assert np.isin(user * 500 + items, keys).sum() == 20
        assert len(np.unique(items)) == 100


def test_short_history_is_sampled_with_replacement():
    keys = np.array([501, 502], dtype=np.int64)
    user, items = bench.request_items(keys, 500, np.random.default_rng(2))
    assert user == 1
    assert np.isin(user * 500 + items, keys).sum() == 20
    assert len(np.unique(items[~np.isin(user * 500 + items, keys)])) == 80
