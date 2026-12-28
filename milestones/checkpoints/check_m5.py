import json, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(os.environ.get("STUDYLEDGER_TEST_ROOT", Path(__file__).resolve().parents[2] / "environment")).resolve()))
from app import BackfillJob, CutoverController, Database, LegacyStore, OutboxWriter, ShardStore, seed_database
errs = []
with tempfile.TemporaryDirectory() as d:
    db = Database(os.path.join(d, "t.db")); seed_database(db); ss = ShardStore(db); ob = OutboxWriter(db); ls = LegacyStore(db, ob, ss); bf = BackfillJob(db, ss); cc = CutoverController(db, ss, bf)
    while not bf.run_backfill_chunk("j", batch_size=20)["done"]: pass
    cc.transition_stage("shard_primary")
    ls.write_record("inflight", "stu-01", "CS1", "q", 99.0)
    cc.rollback(actor="sre", reason="test")
    if not cc.verify_audit_chain()["valid"]: errs.append("audit invalid")
    if not any(r["record_id"] == "inflight" for r in ls.get_student_progress("stu-01")): errs.append("lost write on rollback")
    db.execute("UPDATE cutover_audit SET reason='bad' WHERE seq=1")
    if cc.verify_audit_chain()["valid"]: errs.append("tamper missed")
    db.close()
print(json.dumps({"checkpoint": "m5", "passed": not errs, "errors": errs}))
sys.exit(0 if not errs else 1)
