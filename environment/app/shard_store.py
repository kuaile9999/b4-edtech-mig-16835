"""Baseline v1 shard store (broken constant-0 shard hash, resurrects tombstones)."""
from __future__ import annotations

from .db import Database


class ShardStore:
    def __init__(self, db: Database) -> None:
        self.db = db

    def shard_for_student(self, student_id: str) -> int:
        return 0  # BUG v1: hot-shard skew

    def table_for_shard(self, shard_id: int) -> str:
        if shard_id not in (0, 1, 2, 3):
            raise ValueError("Invalid shard_id")
        return f"shard_{shard_id}_records"

    def upsert_record(self, record: dict, conn=None) -> dict:
        sid = self.shard_for_student(record["student_id"])
        tbl = self.table_for_shard(sid)
        target = conn if conn is not None else self.db
        target.execute(
            f"""INSERT OR REPLACE INTO {tbl}
                (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                record["record_id"],
                record["student_id"],
                record["course_id"],
                record["record_type"],
                float(record["score"]),
                int(record["version"]),
                int(bool(record.get("is_deleted", 0))),
                record["updated_at"],
            ),
        )
        return {"applied": True, "reason": "upserted", "shard_id": sid}

    def get_record(self, record_id: str, student_id: str) -> dict | None:
        tbl = self.table_for_shard(self.shard_for_student(student_id))
        row = self.db.fetchone(f"SELECT * FROM {tbl} WHERE record_id = ?", (record_id,))
        return dict(row) if row else None

    def get_student_records(self, student_id: str, include_deleted: bool = False) -> list[dict]:
        tbl = self.table_for_shard(self.shard_for_student(student_id))
        q = f"SELECT * FROM {tbl} WHERE student_id = ?"
        if not include_deleted:
            q += " AND is_deleted = 0"
        q += " ORDER BY record_id ASC"
        return [dict(r) for r in self.db.fetchall(q, (student_id,))]

    def shard_distribution(self) -> dict[int, int]:
        raise NotImplementedError("shard_distribution not implemented in baseline v1")

    def all_shard_records(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for i in range(4):
            for r in self.db.fetchall(f"SELECT * FROM shard_{i}_records"):
                out[r["record_id"]] = dict(r)
        return out
