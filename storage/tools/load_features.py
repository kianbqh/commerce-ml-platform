"""Load a platform feature export into the LSM store.

  python storage/tools/load_features.py --features <COMMERCE_CACHE>/features --stage test --db /tmp/pairs.lsm

Reads {stage}_pair_keys.npy / {stage}_pair_values.npy written by recsys.data.export().
"""
import argparse
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kvstore import PairHistoryStore  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--features", required=True, type=Path)
    ap.add_argument("--stage", default="test", choices=["validation", "test"])
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--compact", action="store_true")
    a = ap.parse_args()
    keys = np.load(a.features / f"{a.stage}_pair_keys.npy", mmap_mode="r")
    values = np.load(a.features / f"{a.stage}_pair_values.npy", mmap_mode="r")
    t0 = time.perf_counter()
    with PairHistoryStore(a.db) as st:
        st.bulk_load(keys, values, compact=a.compact)
        s = st.stats()
    dt = time.perf_counter() - t0
    print(f"loaded {len(keys):,} pairs in {dt:.1f}s ({len(keys) / dt:,.0f} pairs/s)  stats={s}")


if __name__ == "__main__":
    main()
