"""Migrated v2 balanced shard store with monotonic version & tombstone protection."""
from __future__ import annotations

import hashlib

from .db import Database


class ShardStore:
    def __init__(self, db: Database) -> None:
        self.db = db

    def shard_for_student(self, student_id: str) -> int:
        return int(hashlib.sha256(student_id.encode("utf-8")).hexdigest(), 16) % 4

    def table_for_shard(self, shard_id: int) -> str:
        if shard_id not in (0, 1, 2, 3):
            raise ValueError("Invalid shard_id")
        return f"shard_{shard_id}_records"

    def _upsert_in_tx(self, conn, record: dict) -> dict:
        sid = self.shard_for_student(record["student_id"])
        tbl = self.table_for_shard(sid)
        rid = record["record_id"]
        in_ver = int(record["version"])
        in_del = int(bool(record.get("is_deleted", 0)))
        in_score = float(record["score"])

        existing = conn.execute(f"SELECT * FROM {tbl} WHERE record_id = ?", (rid,)).fetchone()
        if existing is not None:
            ex_ver = int(existing["version"])
            ex_del = int(existing["is_deleted"])
            ex_score = float(existing["score"])
            if in_ver < ex_ver:
                return {"applied": False, "reason": "stale_version", "shard_id": sid}
            if ex_del == 1 and in_del == 0 and in_ver <= ex_ver:
                return {"applied": False, "reason": "tombstone_protected", "shard_id": sid}
            if in_ver == ex_ver and ex_del == in_del and ex_score == in_score:
                return {"applied": False, "reason": "duplicate", "shard_id": sid}

        conn.execute(
            f"""INSERT OR REPLACE INTO {tbl}
                (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (rid, record["student_id"], record["course_id"], record["record_type"], in_score, in_ver, in_del, record["updated_at"]),
        )
        return {"applied": True, "reason": "upserted", "shard_id": sid}

    def upsert_record(self, record: dict, conn=None) -> dict:
        if conn is not None:
            return self._upsert_in_tx(conn, record)
        with self.db.transaction() as tx:
            return self._upsert_in_tx(tx, record)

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
        dist: dict[int, int] = {}
        for i in range(4):
            row = self.db.fetchone(f"SELECT COUNT(*) AS cnt FROM shard_{i}_records")
            dist[i] = int(row["cnt"])
        return dist

    def all_shard_records(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for i in range(4):
            for r in self.db.fetchall(f"SELECT * FROM shard_{i}_records"):
                out[r["record_id"]] = dict(r)
        return out
