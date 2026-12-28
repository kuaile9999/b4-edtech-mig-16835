"""Migrated v2 resumable UTC-cutoff backfill job and parity reconciler."""
from __future__ import annotations

from .db import Database, parse_utc, utc_now_iso


class BackfillJob:
    def __init__(self, db: Database, shard_store) -> None:
        self.db = db
        self.shard_store = shard_store

    def run_backfill_chunk(self, job_name: str = "edtech_v2", batch_size: int = 5, cutoff_iso: str | None = None) -> dict:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        cutoff_dt = parse_utc(cutoff_iso) if cutoff_iso else None
        processed = 0
        applied = 0
        skipped = 0
        now = utc_now_iso()

        with self.db.transaction() as conn:
            cp_row = conn.execute(
                "SELECT last_record_id, processed_count FROM backfill_checkpoints WHERE job_name = ?",
                (job_name,),
            ).fetchone()
            last_id = cp_row["last_record_id"] if cp_row else ""
            total_prev = int(cp_row["processed_count"]) if cp_row else 0

            all_after = conn.execute(
                "SELECT * FROM legacy_records WHERE record_id > ? ORDER BY record_id ASC",
                (last_id,),
            ).fetchall()
            eligible = [
                dict(r)
                for r in all_after
                if cutoff_dt is None or parse_utc(r["updated_at"]) <= cutoff_dt
            ]
            chunk = eligible[:batch_size]
            new_last = last_id
            for rec in chunk:
                res = self.shard_store.upsert_record(rec, conn=conn)
                if res["applied"]:
                    applied += 1
                else:
                    skipped += 1
                processed += 1
                if rec["record_id"] > new_last:
                    new_last = rec["record_id"]

            if new_last >= last_id:
                conn.execute(
                    """INSERT OR REPLACE INTO backfill_checkpoints
                       (job_name, last_record_id, processed_count, updated_at)
                       VALUES (?, ?, ?, ?)""",
                    (job_name, new_last, total_prev + processed, now),
                )
            done = len(eligible) <= len(chunk)
        return {
            "processed": processed,
            "applied": applied,
            "skipped": skipped,
            "checkpoint": new_last,
            "done": done,
        }

    def set_checkpoint_safe(self, job_name: str, candidate_id: str) -> str:
        now = utc_now_iso()
        with self.db.transaction() as conn:
            row = conn.execute(
                "SELECT last_record_id, processed_count FROM backfill_checkpoints WHERE job_name = ?",
                (job_name,),
            ).fetchone()
            current = row["last_record_id"] if row else ""
            count = int(row["processed_count"]) if row else 0
            if candidate_id > current:
                conn.execute(
                    """INSERT OR REPLACE INTO backfill_checkpoints
                       (job_name, last_record_id, processed_count, updated_at)
                       VALUES (?, ?, ?, ?)""",
                    (job_name, candidate_id, count, now),
                )
                return candidate_id
            return current

    def reconcile_all(self) -> dict:
        legacy_rows = {r["record_id"]: dict(r) for r in self.db.fetchall("SELECT * FROM legacy_records")}
        shard_rows = self.shard_store.all_shard_records()

        missing_in_shard = []
        value_mismatches = []
        tombstone_mismatches = []
        matched = 0

        for rid, lrow in sorted(legacy_rows.items()):
            srow = shard_rows.get(rid)
            if srow is None:
                missing_in_shard.append(rid)
                continue
            if int(lrow["is_deleted"]) != int(srow["is_deleted"]):
                tombstone_mismatches.append(rid)
                continue
            if (
                lrow["student_id"] != srow["student_id"]
                or lrow["course_id"] != srow["course_id"]
                or float(lrow["score"]) != float(srow["score"])
                or int(lrow["version"]) != int(srow["version"])
            ):
                value_mismatches.append(rid)
                continue
            matched += 1

        extra_in_shard = sorted(rid for rid in shard_rows if rid not in legacy_rows)
        parity_ok = not (missing_in_shard or value_mismatches or tombstone_mismatches or extra_in_shard)
        return {
            "total_legacy": len(legacy_rows),
            "matched": matched,
            "missing_in_shard": missing_in_shard,
            "value_mismatches": value_mismatches,
            "tombstone_mismatches": tombstone_mismatches,
            "extra_in_shard": extra_in_shard,
            "parity_ok": parity_ok,
        }
