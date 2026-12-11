"""Online feature-store benchmark: LSM engine vs the in-memory searchsorted baseline used by recsys.features.

  python storage/bench/bench_feature_store.py --pairs 2000000 --requests 5000

Workload = the serving pattern: one user, 100 candidate products per request (20 true purchase-history pairs,
80 misses), single thread, per-request latency. Synthetic keys at Instacart scale (users x 49,688 products); real
numbers need your exported features: use storage/tools/load_features.py + --features <dir>.
"""
import argparse
import json
import hashlib
import platform
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kvstore import PairHistoryStore, find_lib  # noqa: E402


def pct(a, q):
    return float(np.percentile(a, q))


def request_items(keys, n_items, rng):
    """One user's 20 historical draws plus 80 guaranteed unseen products.

    Historical draws use replacement only when the user has fewer than 20 pairs.
    This is a controlled lookup microbenchmark, not actual ranked candidates.
    """
    key = int(keys[int(rng.integers(len(keys)))])
    user = key // n_items
    lo, hi = np.searchsorted(keys, [user * n_items, (user + 1) * n_items])
    history = np.asarray(keys[lo:hi]) % n_items
    if len(history) > n_items - 80:
        raise ValueError("selected user has fewer than 80 unseen products")
    hits = rng.choice(history, 20, replace=len(history) < 20)
    misses = []
    while len(misses) < 80:
        draws = rng.choice(n_items, 160, replace=False)
        pool = np.unique(np.concatenate([misses, draws[~np.isin(draws, history)]]))
        misses = rng.choice(pool, min(80, len(pool)), replace=False)
    items = np.concatenate([hits, misses]).astype(np.int64)
    rng.shuffle(items)
    return user, items


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", type=int, default=2_000_000)
    ap.add_argument("--users", type=int, default=206_209)
    ap.add_argument("--items", type=int, default=49_688)
    ap.add_argument("--requests", type=int, default=5000)
    ap.add_argument("--features", type=Path, help="use a real export instead of synthetic data")
    ap.add_argument("--stage", default="test", choices=["validation", "test"])
    ap.add_argument("--db", type=Path)
    ap.add_argument("--out", type=Path, default=Path("storage/results/feature_store_bench.json"))
    a = ap.parse_args()
    if a.requests < 1 or a.items < 160:
        ap.error("requests must be positive and the synthetic catalog must contain at least 160 items")
    if a.db and a.db.exists() and any(a.db.iterdir()):
        ap.error("--db must be empty or new, so the load measurement has no previous database contents")
    rng = np.random.default_rng(0)
    if a.features:
        keys = np.load(a.features / f"{a.stage}_pair_keys.npy", mmap_mode="r")
        vals = np.load(a.features / f"{a.stage}_pair_values.npy", mmap_mode="r")
        n_items = int(np.load(a.features / "product_ids.npy", mmap_mode="r").shape[0])
        source = "real Instacart feature export"
    else:
        keys = np.unique(rng.integers(0, a.users * a.items, a.pairs, dtype=np.int64))
        vals = rng.random((len(keys), 3), dtype=np.float32)
        n_items = a.items
        source = "synthetic (uniform keys)"
    n = len(keys)
    if not n:
        ap.error("feature export must contain at least one pair")
    tmp = None if a.db else Path(tempfile.mkdtemp(prefix="pairs_lsm_"))
    db = a.db or tmp / "db"
    res = {"source": source, "pairs": int(n), "n_items": n_items,
           "started_utc": datetime.now(timezone.utc).isoformat(), "python": sys.version,
           "platform": platform.platform(), "seed": 0, "requests": a.requests,
           "candidates_per_request": 100, "hits_per_request": 20, "misses_per_request": 80,
           "user_sampling": "uniform historical pair, then its user (history-size weighted, not uniform users)",
           "workload": "single user; 20 historical draws (replacement only for short histories), 80 distinct guaranteed misses",
           "timer": "perf_counter; one thread; ordered LSM then numpy; no excluded warmups; load includes flush and compact, excludes database open, mmap setup and source hashes",
           "source_files": {}}
    library = find_lib()
    if library:
        with library.open("rb") as fh:
            res["engine_library_sha256"] = hashlib.file_digest(fh, "sha256").hexdigest()
    if a.features:
        for name in [f"{a.stage}_pair_keys.npy", f"{a.stage}_pair_values.npy", "product_ids.npy", "manifest.json"]:
            path = a.features / name
            with path.open("rb") as fh:
                res["source_files"][name] = {"bytes": path.stat().st_size, "sha256": hashlib.file_digest(fh, "sha256").hexdigest()}
    try:
        with PairHistoryStore(db) as st:
            print(json.dumps({"event": "load_started", "source": source, "pairs": int(n),
                              "engine_library_sha256": res.get("engine_library_sha256")}), flush=True)
            t0 = time.perf_counter()
            st.bulk_load(keys, vals, compact=True)
            res["load_seconds"] = time.perf_counter() - t0
            print(json.dumps({"event": "load_complete", "seconds": res["load_seconds"]}), flush=True)
            res["load_pairs_per_s"] = n / res["load_seconds"]
            res["engine_stats_after_load"] = st.stats()
            lat_kv, lat_np = [], []
            kcopy = np.asarray(keys)
            vcopy = np.asarray(vals)
            for r in range(a.requests):
                u, items = request_items(kcopy, n_items, rng)
                uu = np.full(100, u, dtype=np.int64)
                t = time.perf_counter()
                got = st.pair_history(uu, items, n_items)
                lat_kv.append((time.perf_counter() - t) * 1e6)
                t = time.perf_counter()
                q = uu * n_items + items
                pos = np.minimum(np.searchsorted(kcopy, q), n - 1)
                want = np.where((kcopy[pos] == q)[:, None], vcopy[pos], 0.0)
                lat_np.append((time.perf_counter() - t) * 1e6)
                assert np.count_nonzero(kcopy[pos] == q) == 20, "workload must have exactly 20 hits"
                assert np.array_equal(got, want.astype(np.float32)), "store and baseline disagree"
            res["engine_stats_after_reads"] = st.stats()
        res["lsm_request_us"] = {"p50": pct(lat_kv, 50), "p99": pct(lat_kv, 99), "mean": float(np.mean(lat_kv))}
        res["searchsorted_request_us"] = {"p50": pct(lat_np, 50), "p99": pct(lat_np, 99), "mean": float(np.mean(lat_np))}
        res["lsm_lookups_per_s"] = 100 / (np.mean(lat_kv) / 1e6)
        res["db_bytes"] = sum(f.stat().st_size for f in Path(db).rglob("*") if f.is_file())
        res["parity_checked_requests"] = a.requests
        res["lsm_request_us_samples"] = lat_kv
        res["searchsorted_request_us_samples"] = lat_np
        res["finished_utc"] = datetime.now(timezone.utc).isoformat()
    finally:
        if tmp:
            shutil.rmtree(tmp, ignore_errors=True)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(res, indent=2))
    print(json.dumps({k: v for k, v in res.items() if not k.startswith("engine_stats") and not k.endswith("_samples")}, indent=2))


if __name__ == "__main__":
    main()
