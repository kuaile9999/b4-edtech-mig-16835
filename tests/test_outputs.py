"""40 unittest/pytest-compatible grading tests for StudyLedger (b4_edtech_mig_16835)."""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT_ENV = os.environ.get("STUDYLEDGER_TEST_ROOT")
PKG_ROOT = Path(__file__).resolve().parent.parent
APP_PARENT = Path(ROOT_ENV).resolve() if ROOT_ENV else (PKG_ROOT / "environment")
if str(APP_PARENT) not in sys.path:
    sys.path.insert(0, str(APP_PARENT))

from app import BackfillJob, CutoverController, Database, LegacyStore, OutboxWriter, ShardStore, seed_database  # noqa: E402


def make_stack(db_path: str):
    db = Database(db_path)
    seed_database(db)
    shards = ShardStore(db)
    outbox = OutboxWriter(db)
    legacy = LegacyStore(db, outbox_writer=outbox, shard_store=shards)
    backfill = BackfillJob(db, shards)
    cutover = CutoverController(db, shards, backfill)
    return db, shards, outbox, legacy, backfill, cutover


class StudyLedgerTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmp.name, "studyledger.db")
        self.db, self.shards, self.outbox, self.legacy, self.backfill, self.cutover = make_stack(self.db_path)

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()


class TestBaseline(StudyLedgerTestBase):
    def test_01_seed_records_count(self):
        self.assertEqual(len(self.db.fetchall("SELECT * FROM legacy_records")), 16)

    def test_02_legacy_read_filters_deleted(self):
        rows = self.legacy.get_student_progress("stu-02")
        self.assertEqual([r["record_id"] for r in rows], ["rec-003"])

    def test_03_legacy_write_inserts_record(self):
        r = self.legacy.write_record("rec-900", "stu-99", "CS101", "quiz", 90.0)
        self.assertEqual(r["version"], 1)
        got = self.legacy.get_student_progress("stu-99")
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["score"], 90.0)

    def test_04_legacy_write_increments_version(self):
        self.legacy.write_record("rec-901", "stu-99", "CS101", "quiz", 50.0)
        r2 = self.legacy.write_record("rec-901", "stu-99", "CS101", "quiz", 85.0)
        self.assertEqual(r2["version"], 2)

    def test_05_legacy_soft_delete_hides_record(self):
        self.assertTrue(self.legacy.soft_delete("rec-001"))
        self.assertFalse(self.legacy.soft_delete("rec-001"))
        self.assertEqual([r["record_id"] for r in self.legacy.get_student_progress("stu-01")], ["rec-002"])

    def test_06_initial_cutover_stage_legacy_only(self):
        self.assertEqual(self.cutover.get_state()["stage"], "legacy_only")

    def test_07_table_for_shard_validates_bounds(self):
        self.assertEqual(self.shards.table_for_shard(3), "shard_3_records")
        with self.assertRaises(ValueError):
            self.shards.table_for_shard(4)

    def test_08_v1_read_contract_keys(self):
        row = self.legacy.get_student_progress("stu-01")[0]
        self.assertEqual(set(row.keys()), {"record_id", "student_id", "course_id", "record_type", "score", "version", "updated_at"})


class TestMigrationAndCutover(StudyLedgerTestBase):
    # --- M1: Sharding & Tombstones ---
    def test_09_migration_v2_recorded(self):
        rows = {r["version"] for r in self.db.fetchall("SELECT version FROM schema_migrations")}
        self.assertIn("v1_baseline", rows)
        self.assertIn("v2_studyledger_sharded_migration", rows)

    def test_10_shard_hash_deterministic_and_balanced(self):
        assigned = {self.shards.shard_for_student(f"stu-{i:03d}") for i in range(60)}
        self.assertEqual(assigned, {0, 1, 2, 3})
        self.assertEqual(self.shards.shard_for_student("stu-042"), self.shards.shard_for_student("stu-042"))

    def test_11_shard_distribution_counts_all_4(self):
        for i in range(24):
            self.shards.upsert_record({
                "record_id": f"d-{i}", "student_id": f"student-{i}", "course_id": "CS101",
                "record_type": "quiz", "score": 70.0, "version": 1, "is_deleted": 0, "updated_at": "2026-05-01T00:00:00Z",
            })
        dist = self.shards.shard_distribution()
        self.assertEqual(sum(dist.values()), 24)
        self.assertTrue(all(v > 0 for v in dist.values()))

    def test_12_stale_version_ignored(self):
        base = {"record_id": "sv-1", "student_id": "stu-1", "course_id": "M1", "record_type": "quiz", "score": 90.0, "version": 3, "is_deleted": 0, "updated_at": "2026-05-01T00:00:00Z"}
        self.assertTrue(self.shards.upsert_record(base)["applied"])
        stale = {**base, "score": 10.0, "version": 2}
        res = self.shards.upsert_record(stale)
        self.assertFalse(res["applied"])
        self.assertEqual(res["reason"], "stale_version")
        self.assertEqual(self.shards.get_record("sv-1", "stu-1")["score"], 90.0)

    def test_13_tombstone_never_resurrected(self):
        tomb = {"record_id": "tb-1", "student_id": "stu-1", "course_id": "M1", "record_type": "quiz", "score": 80.0, "version": 2, "is_deleted": 1, "updated_at": "2026-05-02T00:00:00Z"}
        self.shards.upsert_record(tomb)
        replay = {**tomb, "is_deleted": 0}
        res = self.shards.upsert_record(replay)
        self.assertFalse(res["applied"])
        self.assertEqual(res["reason"], "tombstone_protected")
        self.assertEqual(self.shards.get_record("tb-1", "stu-1")["is_deleted"], 1)

    def test_14_duplicate_upsert_idempotent(self):
        rec = {"record_id": "dp-1", "student_id": "stu-1", "course_id": "M1", "record_type": "quiz", "score": 80.0, "version": 1, "is_deleted": 0, "updated_at": "2026-05-01T00:00:00Z"}
        self.assertTrue(self.shards.upsert_record(rec)["applied"])
        res = self.shards.upsert_record(rec)
        self.assertFalse(res["applied"])
        self.assertEqual(res["reason"], "duplicate")

    # --- M2: Outbox & Dual-Write ---
    def test_15_legacy_write_emits_outbox_event(self):
        self.legacy.write_record("ob-1", "stu-10", "CS101", "quiz", 88.0)
        evs = self.db.fetchall("SELECT * FROM outbox_events WHERE record_id = 'ob-1'")
        self.assertEqual(len(evs), 1)
        self.assertEqual(evs[0]["event_type"], "record_upserted")

    def test_16_outbox_dispatch_pending_updates_shards(self):
        self.legacy.write_record("ob-2", "stu-10", "CS101", "quiz", 77.0)
        res = self.outbox.dispatch_pending(self.shards)
        self.assertEqual(res["dispatched"], 1)
        self.assertEqual(res["applied"], 1)
        self.assertIsNotNone(self.shards.get_record("ob-2", "stu-10"))
        self.assertEqual(len(self.db.fetchall("SELECT * FROM outbox_events WHERE status = 'pending'")), 0)

    def test_17_soft_delete_emits_delete_event_and_tombstone(self):
        self.cutover.transition_stage("dual_write")
        self.legacy.write_record("sd-1", "stu-11", "MATH101", "quiz", 60.0)
        self.assertTrue(self.legacy.soft_delete("sd-1"))
        self.assertEqual(self.shards.get_record("sd-1", "stu-11")["is_deleted"], 1)
        evs = self.db.fetchall("SELECT event_type FROM outbox_events WHERE record_id = 'sd-1' ORDER BY event_id ASC")
        self.assertEqual([e["event_type"] for e in evs], ["record_upserted", "record_deleted"])

    def test_18_dual_write_keeps_legacy_and_shard_synced(self):
        self.cutover.transition_stage("dual_write")
        self.legacy.write_record("dw-1", "stu-12", "BIO101", "progress", 95.0)
        self.assertEqual(self.shards.get_record("dw-1", "stu-12")["score"], 95.0)

    def test_19_concurrent_12_threads_dual_write(self):
        self.cutover.transition_stage("dual_write")
        errs = []

        def writer(i):
            try:
                self.legacy.write_record(f"cw-{i}", f"stu-{i}", "CS101", "quiz", 50.0 + i)
            except Exception as e:
                errs.append(e)

        ts = [threading.Thread(target=writer, args=(i,)) for i in range(12)]
        for t in ts: t.start()
        for t in ts: t.join()
        self.assertEqual(errs, [])
        for i in range(12):
            self.assertIsNotNone(self.shards.get_record(f"cw-{i}", f"stu-{i}"))

    def test_20_atomic_rollback_if_outbox_fails(self):
        class FailingOutbox:
            def emit(self, *args, **kwargs):
                raise RuntimeError("injected outbox failure")

        bad_legacy = LegacyStore(self.db, outbox_writer=FailingOutbox(), shard_store=self.shards)
        before = len(self.db.fetchall("SELECT * FROM legacy_records"))
        with self.assertRaises(RuntimeError):
            bad_legacy.write_record("fail-1", "stu-1", "CS101", "quiz", 10.0)
        self.assertEqual(len(self.db.fetchall("SELECT * FROM legacy_records")), before)

    # --- M3: Backfill & Reconciler ---
    def test_21_backfill_chunked_resumes_cleanly(self):
        c1 = self.backfill.run_backfill_chunk("j1", batch_size=5)
        self.assertEqual(c1["processed"], 5)
        self.assertFalse(c1["done"])
        c2 = self.backfill.run_backfill_chunk("j1", batch_size=5)
        self.assertEqual(c2["processed"], 5)
        self.assertGreater(c2["checkpoint"], c1["checkpoint"])
        c3 = self.backfill.run_backfill_chunk("j1", batch_size=10)
        self.assertEqual(c3["processed"], 6)
        self.assertTrue(c3["done"])
        self.assertTrue(self.backfill.reconcile_all()["parity_ok"])

    def test_22_backfill_idempotent_rerun_no_duplicates(self):
        while not self.backfill.run_backfill_chunk("j2", batch_size=8)["done"]:
            pass
        c_extra = self.backfill.run_backfill_chunk("j2", batch_size=8)
        self.assertEqual(c_extra["processed"], 0)
        self.assertEqual(len(self.shards.all_shard_records()), 16)

    def test_23_backfill_utc_timezone_cutoff(self):
        # rec-002 updated_at is 2026-05-01T18:00:00+08:00 == 2026-05-01T10:00:00Z
        # rec-005 updated_at is 2026-05-03T07:00:00-05:00 == 2026-05-03T12:00:00Z
        res = self.backfill.run_backfill_chunk("tz", batch_size=20, cutoff_iso="2026-05-01T10:30:00Z")
        got = set(self.shards.all_shard_records().keys())
        self.assertIn("rec-001", got)
        self.assertIn("rec-002", got)
        self.assertNotIn("rec-003", got)
        self.assertNotIn("rec-005", got)
        self.assertEqual(res["processed"], 2)

    def test_24_backfill_preserves_tombstones(self):
        while not self.backfill.run_backfill_chunk("tb", batch_size=20)["done"]:
            pass
        self.assertEqual(self.shards.get_record("rec-004", "stu-02")["is_deleted"], 1)
        self.assertEqual(self.shards.get_record("rec-010", "stu-05")["is_deleted"], 1)

    def test_25_checkpoint_never_regresses(self):
        self.assertEqual(self.backfill.set_checkpoint_safe("cp", "rec-010"), "rec-010")
        self.assertEqual(self.backfill.set_checkpoint_safe("cp", "rec-003"), "rec-010")
        self.assertEqual(self.backfill.set_checkpoint_safe("cp", "rec-015"), "rec-015")

    def test_26_reconcile_detects_missing_and_mismatch(self):
        r0 = self.backfill.reconcile_all()
        self.assertFalse(r0["parity_ok"])
        self.assertEqual(len(r0["missing_in_shard"]), 16)
        while not self.backfill.run_backfill_chunk("rec", batch_size=20)["done"]:
            pass
        sid = self.shards.shard_for_student("stu-01")
        self.db.execute(f"UPDATE shard_{sid}_records SET score = 1.0 WHERE record_id = 'rec-001'")
        r1 = self.backfill.reconcile_all()
        self.assertFalse(r1["parity_ok"])
        self.assertIn("rec-001", r1["value_mismatches"])

    def test_27_reconcile_detects_tombstone_mismatch(self):
        while not self.backfill.run_backfill_chunk("rec2", batch_size=20)["done"]:
            pass
        sid = self.shards.shard_for_student("stu-02")
        self.db.execute(f"UPDATE shard_{sid}_records SET is_deleted = 0 WHERE record_id = 'rec-004'")
        r = self.backfill.reconcile_all()
        self.assertFalse(r["parity_ok"])
        self.assertIn("rec-004", r["tombstone_mismatches"])

    def test_28_reconcile_detects_extra_in_shard(self):
        while not self.backfill.run_backfill_chunk("rec3", batch_size=20)["done"]:
            pass
        self.shards.upsert_record({
            "record_id": "extra-99", "student_id": "stu-01", "course_id": "X",
            "record_type": "quiz", "score": 1.0, "version": 1, "is_deleted": 0, "updated_at": "2026-05-09T00:00:00Z",
        })
        r = self.backfill.reconcile_all()
        self.assertFalse(r["parity_ok"])
        self.assertIn("extra-99", r["extra_in_shard"])

    # --- M4 & M5: Cutover, Shadow, Canary, Rollback & Audit ---
    def test_29_cutover_blocks_unreconciled_shard_primary(self):
        with self.assertRaises(ValueError):
            self.cutover.transition_stage("shard_primary")
        self.assertEqual(self.cutover.get_state()["stage"], "legacy_only")

    def test_30_cutover_blocks_unreconciled_canary(self):
        with self.assertRaises(ValueError):
            self.cutover.transition_stage("canary", canary_pct=20)

    def test_31_cutover_invalid_stage_or_pct_rejected(self):
        with self.assertRaises(ValueError):
            self.cutover.transition_stage("bogus_stage")
        with self.assertRaises(ValueError):
            self.cutover.transition_stage("dual_write", canary_pct=150)

    def test_32_shadow_read_reports_parity_and_diffs(self):
        d0 = self.cutover.shadow_read("stu-01")
        self.assertFalse(d0["parity_ok"])
        while not self.backfill.run_backfill_chunk("sh", batch_size=20)["done"]:
            pass
        d1 = self.cutover.shadow_read("stu-01")
        self.assertTrue(d1["parity_ok"])
        self.assertEqual(d1["diffs"], [])

    def test_33_canary_routing_deterministic_split(self):
        while not self.backfill.run_backfill_chunk("cn", batch_size=20)["done"]:
            pass
        self.cutover.transition_stage("canary", canary_pct=50)
        sources = {self.cutover.route_read(f"stu-{i:03d}")[0] for i in range(40)}
        self.assertEqual(sources, {"legacy", "shard"})
        self.assertEqual(self.cutover.route_read("stu-007")[0], self.cutover.route_read("stu-007")[0])

    def test_34_shard_primary_write_reverse_syncs_legacy(self):
        while not self.backfill.run_backfill_chunk("sp", batch_size=20)["done"]:
            pass
        self.cutover.transition_stage("shard_primary")
        self.legacy.write_record("sp-1", "stu-03", "CS201", "quiz", 98.0)
        src, rows = self.cutover.route_read("stu-03")
        self.assertEqual(src, "shard")
        self.assertTrue(any(r["record_id"] == "sp-1" for r in rows))
        self.assertTrue(any(r["record_id"] == "sp-1" for r in self.legacy.get_student_progress("stu-03")))

    def test_35_rollback_preserves_in_flight_writes(self):
        while not self.backfill.run_backfill_chunk("rb", batch_size=20)["done"]:
            pass
        self.cutover.transition_stage("shard_primary")
        self.legacy.write_record("rb-1", "stu-08", "CS999", "quiz", 99.0)
        # Also simulate shard-only record
        self.shards.upsert_record({
            "record_id": "rb-shard-only", "student_id": "stu-08", "course_id": "CS998",
            "record_type": "quiz", "score": 77.0, "version": 1, "is_deleted": 0, "updated_at": "2026-05-10T00:00:00Z",
        })
        rb = self.cutover.rollback(actor="sre", reason="latency_spike")
        self.assertEqual(rb["stage"], "dual_write")
        ids = {r["record_id"] for r in self.legacy.get_student_progress("stu-08")}
        self.assertIn("rb-1", ids)
        self.assertIn("rb-shard-only", ids)

    def test_36_cutover_audit_chain_valid_after_transitions(self):
        self.cutover.transition_stage("dual_write", actor="ops1")
        while not self.backfill.run_backfill_chunk("au", batch_size=20)["done"]:
            pass
        self.cutover.transition_stage("shadow_read", actor="ops2")
        self.cutover.transition_stage("shard_primary", actor="ops3")
        self.cutover.rollback(actor="sre")
        res = self.cutover.verify_audit_chain()
        self.assertTrue(res["valid"])
        self.assertEqual(res["count"], 4)

    def test_37_audit_chain_detects_payload_tamper(self):
        self.cutover.transition_stage("dual_write")
        self.db.execute("UPDATE cutover_audit SET reason = 'forged' WHERE seq = 1")
        res = self.cutover.verify_audit_chain()
        self.assertFalse(res["valid"])
        self.assertEqual(res["broken_seq"], 1)
        self.assertEqual(res["reason"], "entry_hash_mismatch")

    def test_38_audit_chain_detects_prev_hash_break(self):
        self.cutover.transition_stage("dual_write")
        self.cutover.transition_stage("shadow_read")
        self.db.execute("UPDATE cutover_audit SET prev_hash = ? WHERE seq = 2", ("a" * 64,))
        res = self.cutover.verify_audit_chain()
        self.assertFalse(res["valid"])
        self.assertEqual(res["broken_seq"], 2)
        self.assertEqual(res["reason"], "prev_hash_mismatch")

    def test_39_v1_read_unchanged_after_full_cutover(self):
        before = self.legacy.get_student_progress("stu-06")
        while not self.backfill.run_backfill_chunk("v1", batch_size=20)["done"]:
            pass
        self.cutover.transition_stage("shard_primary")
        after = self.legacy.get_student_progress("stu-06")
        self.assertEqual(before, after)

    def test_40_backfill_negative_batch_size_rejected(self):
        with self.assertRaises(ValueError):
            self.backfill.run_backfill_chunk("bad", batch_size=0)


if __name__ == "__main__":
    unittest.main()
