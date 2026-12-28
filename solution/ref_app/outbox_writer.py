"""Migrated v2 transactional outbox writer with atomic shard dispatch."""
from __future__ import annotations

import json

from .db import Database, canonical_json, utc_now_iso


class OutboxWriter:
    def __init__(self, db: Database) -> None:
        self.db = db

    def _emit_in_tx(self, conn, event_type: str, record: dict, status: str = "pending") -> dict:
        now = utc_now_iso()
        pj = canonical_json(record)
        dispatched_at = now if status == "dispatched" else None
        cur = conn.execute(
            """INSERT INTO outbox_events
               (event_type, record_id, student_id, payload_json, status, created_at, dispatched_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (event_type, record["record_id"], record["student_id"], pj, status, now, dispatched_at),
        )
        return {
            "event_id": cur.lastrowid,
            "event_type": event_type,
            "record_id": record["record_id"],
            "status": status,
        }

    def emit(self, event_type: str, record: dict, conn=None, status: str = "pending") -> dict:
        if conn is not None:
            return self._emit_in_tx(conn, event_type, record, status=status)
        with self.db.transaction() as tx:
            return self._emit_in_tx(tx, event_type, record, status=status)

    def dispatch_pending(self, shard_store) -> dict:
        dispatched = 0
        applied = 0
        skipped = 0
        now = utc_now_iso()
        with self.db.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM outbox_events WHERE status = 'pending' ORDER BY event_id ASC"
            ).fetchall()
            for row in rows:
                payload = json.loads(row["payload_json"])
                res = shard_store.upsert_record(payload, conn=conn)
                if res["applied"]:
                    applied += 1
                else:
                    skipped += 1
                conn.execute(
                    "UPDATE outbox_events SET status = 'dispatched', dispatched_at = ? WHERE event_id = ?",
                    (now, row["event_id"]),
                )
                dispatched += 1
        return {"dispatched": dispatched, "applied": applied, "skipped": skipped}
