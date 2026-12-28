"""Migrated v2 legacy store with atomic transactional outbox, dual-write, and reverse sync."""
from __future__ import annotations

from .db import Database, utc_now_iso


class LegacyStore:
    def __init__(self, db: Database, outbox_writer=None, shard_store=None) -> None:
        self.db = db
        self.outbox_writer = outbox_writer
        self.shard_store = shard_store

    def _current_stage(self, conn) -> str:
        row = conn.execute("SELECT stage FROM cutover_state WHERE id = 1").fetchone()
        return row["stage"] if row else "dual_write"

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
        del_flag = int(bool(is_deleted))
        ev_type = "record_deleted" if del_flag == 1 else "record_upserted"
        with self.db.transaction() as conn:
            stage = self._current_stage(conn)
            cur_row = conn.execute("SELECT version FROM legacy_records WHERE record_id = ?", (record_id,)).fetchone()
            version = int(cur_row["version"]) + 1 if cur_row else 1
            rec = {
                "record_id": record_id,
                "student_id": student_id,
                "course_id": course_id,
                "record_type": record_type,
                "score": float(score),
                "version": version,
                "is_deleted": del_flag,
                "updated_at": ts,
            }
            if stage == "shard_primary" and self.shard_store is not None:
                self.shard_store.upsert_record(rec, conn=conn)
                conn.execute(
                    """INSERT OR REPLACE INTO legacy_records
                       (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (record_id, student_id, course_id, record_type, float(score), version, del_flag, ts),
                )
                if self.outbox_writer is not None:
                    self.outbox_writer.emit(ev_type, rec, conn=conn, status="dispatched")
            else:
                conn.execute(
                    """INSERT OR REPLACE INTO legacy_records
                       (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (record_id, student_id, course_id, record_type, float(score), version, del_flag, ts),
                )
                if stage in ("dual_write", "shadow_read", "canary") and self.shard_store is not None:
                    self.shard_store.upsert_record(rec, conn=conn)
                    if self.outbox_writer is not None:
                        self.outbox_writer.emit(ev_type, rec, conn=conn, status="dispatched")
                else:
                    if self.outbox_writer is not None:
                        self.outbox_writer.emit(ev_type, rec, conn=conn, status="pending")
            return rec

    def soft_delete(self, record_id: str, updated_at: str | None = None) -> bool:
        ts = updated_at or utc_now_iso()
        with self.db.transaction() as conn:
            row = conn.execute("SELECT * FROM legacy_records WHERE record_id = ?", (record_id,)).fetchone()
            if not row or int(row["is_deleted"]) == 1:
                return False
            stage = self._current_stage(conn)
            new_ver = int(row["version"]) + 1
            rec = {
                "record_id": row["record_id"],
                "student_id": row["student_id"],
                "course_id": row["course_id"],
                "record_type": row["record_type"],
                "score": float(row["score"]),
                "version": new_ver,
                "is_deleted": 1,
                "updated_at": ts,
            }
            conn.execute(
                "UPDATE legacy_records SET is_deleted = 1, version = ?, updated_at = ? WHERE record_id = ?",
                (new_ver, ts, record_id),
            )
            if stage in ("dual_write", "shadow_read", "canary", "shard_primary") and self.shard_store is not None:
                self.shard_store.upsert_record(rec, conn=conn)
                if self.outbox_writer is not None:
                    self.outbox_writer.emit("record_deleted", rec, conn=conn, status="dispatched")
            elif self.outbox_writer is not None:
                self.outbox_writer.emit("record_deleted", rec, conn=conn, status="pending")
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
