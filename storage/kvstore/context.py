"""Plug the LSM-backed store into the recommender's feature code (needs `recsys` on PYTHONPATH)."""
from recsys.features import Context

from .store import PairHistoryStore


class KVContext(Context):
    """recsys.features.Context whose (user, product) history lookups are served by PairHistoryStore."""

    def __init__(self, dataset, stage: str, store: PairHistoryStore):
        super().__init__(dataset, stage)
        self.store = store

    def pair_history(self, users, items):
        return self.store.pair_history(users, items, self.ds.n_items)
