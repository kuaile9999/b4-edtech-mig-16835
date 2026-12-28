"""Migrated v2 cutover controller: reconciler gate, shadow read, canary router, rollback, hash-chained audit."""
from __future__ import annotations

import hashlib

from .db import Database, GENESIS_HASH, canonical_json, compute_cutover_hash, utc_now_iso

VALID_STAGES = ("legacy_only", "dual_write", "shadow_read", "canary", "shard_primary")


class CutoverController:
    def __init__(self, db: Database, shard_store, backfill_job) -> None:
        self.db = db
        self.shard_store = shard_store
        self.backfill_job = backfill_job

    def _append_audit_in_tx(
        self, conn, event_type: str, actor: str, from_stage: str, to_stage: str, reason: str, payload: dict
    ) -> dict:
        created_at = utc_now_iso()
        pj = canonical_json(payload)
        prev_row = conn.execute("SELECT entry_hash FROM cutover_audit ORDER BY seq DESC LIMIT 1").fetchone()
        prev_hash = prev_row["entry_hash"] if prev_row else GENESIS_HASH
        cur = conn.execute(
            """INSERT INTO cutover_audit
               (event_type, actor, from_stage, to_stage, reason, payload_json, prev_hash, entry_hash, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)""",
            (event_type, actor, from_stage, to_stage, reason, pj, prev_hash, created_at),
        )
        seq = int(cur.lastrowid)
        eh = compute_cutover_hash(seq, event_type, actor, from_stage, to_stage, reason, pj, prev_hash, created_at)
        conn.execute("UPDATE cutover_audit SET entry_hash = ? WHERE seq = ?", (eh, seq))
        return {"seq": seq, "prev_hash": prev_hash, "entry_hash": eh}

    def get_state(self) -> dict:
        row = self.db.fetchone("SELECT stage, canary_pct, updated_at FROM cutover_state WHERE id = 1")
        return dict(row) if row else {"stage": "legacy_only", "canary_pct": 0}

    def transition_stage(self, new_stage: str, actor: str = "ops", reason: str = "", canary_pct: int | None = None) -> dict:
        if new_stage not in VALID_STAGES:
            raise ValueError(f"Unknown cutover stage: {new_stage}")
        if canary_pct is not None and not (0 <= int(canary_pct) <= 100):
            raise ValueError("canary_pct must be between 0 and 100")

        if new_stage in ("canary", "shard_primary"):
            report = self.backfill_job.reconcile_all()
            if not report["parity_ok"]:
                raise ValueError(f"Reconciliation parity check failed before {new_stage}: {report}")

        now = utc_now_iso()
        with self.db.transaction() as conn:
            cur = conn.execute("SELECT stage, canary_pct FROM cutover_state WHERE id = 1").fetchone()
            old_stage = cur["stage"] if cur else "legacy_only"
            pct = int(canary_pct) if canary_pct is not None else (100 if new_stage == "shard_primary" else 0)
            conn.execute(
                "UPDATE cutover_state SET stage = ?, canary_pct = ?, updated_at = ? WHERE id = 1",
                (new_stage, pct, now),
            )
            self._append_audit_in_tx(
                conn,
                "stage_transition",
                actor,
                old_stage,
                new_stage,
                reason,
                {"canary_pct": pct},
            )
        return {"stage": new_stage, "canary_pct": pct}

    def _legacy_active(self, student_id: str) -> list[dict]:
        rows = self.db.fetchall(
            """SELECT record_id, student_id, course_id, record_type, score, version, updated_at
               FROM legacy_records WHERE student_id = ? AND is_deleted = 0 ORDER BY record_id ASC""",
            (student_id,),
        )
        return [dict(r) for r in rows]

    def _shard_active(self, student_id: str) -> list[dict]:
        rows = self.shard_store.get_student_records(student_id, include_deleted=False)
        return [
            {k: r[k] for k in ("record_id", "student_id", "course_id", "record_type", "score", "version", "updated_at")}
            for r in rows
        ]

    def shadow_read(self, student_id: str) -> dict:
        leg = self._legacy_active(student_id)
        sh = self._shard_active(student_id)
        lmap = {r["record_id"]: r for r in leg}
        smap = {r["record_id"]: r for r in sh}
        diffs = []
        for rid in sorted(set(lmap) | set(smap)):
            if lmap.get(rid) != smap.get(rid):
                diffs.append({"record_id": rid, "legacy": lmap.get(rid), "shard": smap.get(rid)})
        return {
            "student_id": student_id,
            "parity_ok": len(diffs) == 0,
            "legacy_count": len(leg),
            "shard_count": len(sh),
            "diffs": diffs,
        }

    def route_read(self, student_id: str) -> tuple[str, list[dict]]:
        st = self.get_state()
        stage = st["stage"]
        if stage == "shard_primary":
            return ("shard", self._shard_active(student_id))
        if stage == "canary":
            bucket = int(hashlib.sha256(student_id.encode("utf-8")).hexdigest(), 16) % 100
            if bucket < int(st["canary_pct"]):
                return ("shard", self._shard_active(student_id))
            return ("legacy", self._legacy_active(student_id))
        return ("legacy", self._legacy_active(student_id))

    def rollback(self, actor: str = "ops", reason: str = "rollback") -> dict:
        now = utc_now_iso()
        with self.db.transaction() as conn:
            cur = conn.execute("SELECT stage FROM cutover_state WHERE id = 1").fetchone()
            old_stage = cur["stage"] if cur else "dual_write"
            # Preserve any shard-only records back into legacy_records
            shard_rows = self.shard_store.all_shard_records()
            preserved = 0
            for rid, srec in shard_rows.items():
                lrow = conn.execute("SELECT version FROM legacy_records WHERE record_id = ?", (rid,)).fetchone()
                if lrow is None or int(srec["version"]) > int(lrow["version"]):
                    conn.execute(
                        """INSERT OR REPLACE INTO legacy_records
                           (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            srec["record_id"],
                            srec["student_id"],
                            srec["course_id"],
                            srec["record_type"],
                            float(srec["score"]),
                            int(srec["version"]),
                            int(srec["is_deleted"]),
                            srec["updated_at"],
                        ),
                    )
                    preserved += 1
            conn.execute("UPDATE cutover_state SET stage = 'dual_write', canary_pct = 0, updated_at = ? WHERE id = 1", (now,))
            self._append_audit_in_tx(
                conn,
                "cutover_rollback",
                actor,
                old_stage,
                "dual_write",
                reason,
                {"preserved_records": preserved},
            )
            total_legacy = int(conn.execute("SELECT COUNT(*) AS c FROM legacy_records").fetchone()["c"])
        return {"stage": "dual_write", "preserved_records": total_legacy, "synced_from_shard": preserved}

    def verify_audit_chain(self) -> dict:
        rows = self.db.fetchall("SELECT * FROM cutover_audit ORDER BY seq ASC")
        expected_prev = GENESIS_HASH
        for r in rows:
            seq = int(r["seq"])
            if r["prev_hash"] != expected_prev:
                return {"valid": False, "count": len(rows), "broken_seq": seq, "reason": "prev_hash_mismatch"}
            recomputed = compute_cutover_hash(
                seq, r["event_type"], r["actor"], r["from_stage"], r["to_stage"], r["reason"], r["payload_json"], r["prev_hash"], r["created_at"]
            )
            if r["entry_hash"] != recomputed:
                return {"valid": False, "count": len(rows), "broken_seq": seq, "reason": "entry_hash_mismatch"}
            expected_prev = r["entry_hash"]
        return {"valid": True, "count": len(rows), "broken_seq": None, "reason": None}
