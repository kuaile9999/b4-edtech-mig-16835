import json, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(os.environ.get("STUDYLEDGER_TEST_ROOT", Path(__file__).resolve().parents[2] / "environment")).resolve()))
from app import BackfillJob, Database, ShardStore, seed_database
errs = []
with tempfile.TemporaryDirectory() as d:
    db = Database(os.path.join(d, "t.db")); seed_database(db); ss = ShardStore(db); bf = BackfillJob(db, ss)
    bf.run_backfill_chunk("j", batch_size=20, cutoff_iso="2026-05-01T10:30:00Z")
    if set(ss.all_shard_records()) != {"rec-001", "rec-002"}: errs.append("utc cutoff wrong")
    while not bf.run_backfill_chunk("j", batch_size=6)["done"]: pass
    if not bf.reconcile_all()["parity_ok"]: errs.append("parity not ok")
    if bf.set_checkpoint_safe("j", "rec-001") < "rec-016": errs.append("checkpoint regressed")
    db.close()
print(json.dumps({"checkpoint": "m3", "passed": not errs, "errors": errs}))
sys.exit(0 if not errs else 1)
