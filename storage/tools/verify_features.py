"""Verify a loaded store against every pair and actual recommendation features.

This reads an existing export; it never exports features or trains a model.
Use an owned writable store: the online-update check restores its original value.
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kvstore import PairHistoryStore
from kvstore.context import KVContext
from recsys.data import Dataset
from recsys.features import Context, make_features


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--features", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--stage", choices=["test", "validation"], default="test")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    ds = Dataset(args.features)
    keys = ds.array(f"{args.stage}_pair_keys")
    values = ds.array(f"{args.stage}_pair_values")
    result = {"started_utc": datetime.now(timezone.utc).isoformat(),
              "pairs": len(keys), "feature_fingerprint": ds.manifest["feature_fingerprint"],
              "split_sha256": ds.manifest["split_sha256"], "stage": args.stage}
    # Check the existing export identity without rewriting it.
    for name in (f"{args.stage}_pair_keys", f"{args.stage}_pair_values"):
        array = ds.array(name)
        digest = hashlib.sha256(str((array.dtype.str, array.shape)).encode())
        digest.update(memoryview(array).cast("B"))
        assert digest.hexdigest() == ds.manifest["array_sha256"][name], f"source hash differs: {name}"
    result["source_array_hashes_match_accepted_manifest"] = True
    # The benchmark process has already closed this DB: this is a genuine reopen.
    with PairHistoryStore(args.db) as store:
        for start in range(0, len(keys), 65536):
            end = min(start + 65536, len(keys))
            got, found = store.get_many(keys[start:end])
            assert found.all(), f"missing loaded pair in chunk {start}"
            np.testing.assert_array_equal(got, values[start:end])
        result["all_pairs_after_reopen_equal"] = True
        rng = np.random.default_rng(73)
        users = rng.choice(ds.n_users, 512, replace=False)
        candidates = rng.integers(ds.n_items, size=(len(users), 100))
        # Half of each user's candidates are sampled from their real history.
        # The remaining uniform draws also include naturally occurring hits.
        for index, user in enumerate(users):
            lo, hi = np.searchsorted(keys, [user * ds.n_items, (user + 1) * ds.n_items])
            candidates[index, :50] = rng.choice(keys[lo:hi] % ds.n_items, 50, replace=hi - lo < 50)
        scores = rng.random(candidates.shape, dtype=np.float32)
        want = make_features(users, candidates, scores, Context(ds, args.stage))
        got = make_features(users, candidates, scores, KVContext(ds, args.stage, store))
        np.testing.assert_array_equal(got, want)
        result.update(feature_rows=len(want), features_per_row=want.shape[1],
                      make_features_exact_equal=True,
                      feature_check_workload="512 seeded users; 100 candidates each (50 historical draws, 50 uniform draws), seeded float32 scores; not learned-model candidate lists")
        old = np.array(values[:1], copy=True)
        updated = old + 1
        store.put_many(keys[:1], updated)
        got, found = store.get_many(keys[:1])
        assert found.all()
        np.testing.assert_array_equal(got, updated)
        store.put_many(keys[:1], old)
        store.flush()
    with PairHistoryStore(args.db) as store:
        got, found = store.get_many(keys[:1])
        assert found.all()
        np.testing.assert_array_equal(got, old)
    result.update(online_update_and_restore_reopen=True,
                  finished_utc=datetime.now(timezone.utc).isoformat())
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
