"""Baseline v1 legacy store (single-table writes, skips outbox & shards)."""
from __future__ import annotations

from .db import Database, utc_now_iso


class LegacyStore:
    def __init__(self, db: Database, outbox_writer=None, shard_store=None) -> None:
        self.db = db
        self.outbox_writer = outbox_writer
        self.shard_store = shard_store

    def write_record(
        self,
        record_id: str,
        student_id: str,
        course_id: str,
        record_type: str,
        score: float,
        is_deleted: bool = False,
        updated_at: str | None = None,
    ) -> dict:
        ts = updated_at or utc_now_iso()
        cur_row = self.db.fetchone("SELECT version FROM legacy_records WHERE record_id = ?", (record_id,))
        version = int(cur_row["version"]) + 1 if cur_row else 1
        rec = {
            "record_id": record_id,
            "student_id": student_id,
            "course_id": course_id,
            "record_type": record_type,
            "score": float(score),
            "version": version,
            "is_deleted": int(bool(is_deleted)),
            "updated_at": ts,
        }
        self.db.execute(
            """INSERT OR REPLACE INTO legacy_records
               (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (record_id, student_id, course_id, record_type, float(score), version, int(bool(is_deleted)), ts),
        )
        return rec

    def soft_delete(self, record_id: str, updated_at: str | None = None) -> bool:
        row = self.db.fetchone("SELECT * FROM legacy_records WHERE record_id = ?", (record_id,))
        if not row or int(row["is_deleted"]) == 1:
            return False
        ts = updated_at or utc_now_iso()
        self.db.execute(
            "UPDATE legacy_records SET is_deleted = 1, version = version + 1, updated_at = ? WHERE record_id = ?",
            (ts, record_id),
        )
        return True

    def get_student_progress(self, student_id: str) -> list[dict]:
        rows = self.db.fetchall(
            """SELECT record_id, student_id, course_id, record_type, score, version, updated_at
               FROM legacy_records
               WHERE student_id = ? AND is_deleted = 0
               ORDER BY record_id ASC""",
            (student_id,),
        )
        return [dict(r) for r in rows]
