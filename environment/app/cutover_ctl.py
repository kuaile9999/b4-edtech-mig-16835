"""Baseline v1 cutover controller (unguarded transitions, no audit chain, no rollback)."""
from __future__ import annotations

from .db import Database, utc_now_iso

VALID_STAGES = ("legacy_only", "dual_write", "shadow_read", "canary", "shard_primary")


class CutoverController:
    def __init__(self, db: Database, shard_store, backfill_job) -> None:
        self.db = db
        self.shard_store = shard_store
        self.backfill_job = backfill_job

    def get_state(self) -> dict:
        row = self.db.fetchone("SELECT stage, canary_pct, updated_at FROM cutover_state WHERE id = 1")
        return dict(row) if row else {"stage": "legacy_only", "canary_pct": 0}

    def transition_stage(self, new_stage: str, actor: str = "ops", reason: str = "", canary_pct: int | None = None) -> dict:
        pct = 0 if canary_pct is None else int(canary_pct)
        self.db.execute(
            "UPDATE cutover_state SET stage = ?, canary_pct = ?, updated_at = ? WHERE id = 1",
            (new_stage, pct, utc_now_iso()),
        )
        return {"stage": new_stage, "canary_pct": pct}

    def shadow_read(self, student_id: str) -> dict:
        raise NotImplementedError("shadow_read not implemented in baseline v1")

    def route_read(self, student_id: str) -> tuple[str, list[dict]]:
        rows = self.db.fetchall(
            """SELECT record_id, student_id, course_id, record_type, score, version, updated_at
               FROM legacy_records WHERE student_id = ? AND is_deleted = 0 ORDER BY record_id ASC""",
            (student_id,),
        )
        return ("legacy", [dict(r) for r in rows])

    def rollback(self, actor: str = "ops", reason: str = "rollback") -> dict:
        raise NotImplementedError("rollback not implemented in baseline v1")

    def verify_audit_chain(self) -> dict:
        raise NotImplementedError("verify_audit_chain not implemented in baseline v1")
