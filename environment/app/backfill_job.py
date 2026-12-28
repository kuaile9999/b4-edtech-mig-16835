"""Baseline v1 backfill job (unimplemented)."""
from __future__ import annotations

from .db import Database


class BackfillJob:
    def __init__(self, db: Database, shard_store) -> None:
        self.db = db
        self.shard_store = shard_store

    def run_backfill_chunk(self, job_name: str = "edtech_v2", batch_size: int = 5, cutoff_iso: str | None = None) -> dict:
        raise NotImplementedError("run_backfill_chunk not implemented in baseline v1")

    def set_checkpoint_safe(self, job_name: str, candidate_id: str) -> str:
        raise NotImplementedError("set_checkpoint_safe not implemented in baseline v1")

    def reconcile_all(self) -> dict:
        raise NotImplementedError("reconcile_all not implemented in baseline v1")
