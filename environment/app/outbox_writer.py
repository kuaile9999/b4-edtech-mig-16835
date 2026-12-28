"""Baseline v1 outbox writer (missing atomic dispatch)."""
from __future__ import annotations

import json

from .db import Database, utc_now_iso


class OutboxWriter:
    def __init__(self, db: Database) -> None:
        self.db = db

    def emit(self, event_type: str, record: dict, conn=None) -> dict:
        now = utc_now_iso()
        pj = json.dumps(record, sort_keys=True, separators=(",", ":"))
        target = conn if conn is not None else self.db
        cur = target.execute(
            """INSERT INTO outbox_events
               (event_type, record_id, student_id, payload_json, status, created_at)
               VALUES (?, ?, ?, ?, 'pending', ?)""",
            (event_type, record["record_id"], record["student_id"], pj, now),
        )
        return {"event_id": cur.lastrowid, "event_type": event_type, "record_id": record["record_id"], "status": "pending"}

    def dispatch_pending(self, shard_store) -> dict:
        raise NotImplementedError("dispatch_pending not implemented in baseline v1")
