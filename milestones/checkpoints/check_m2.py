import json, os, sys, tempfile, threading
from pathlib import Path
sys.path.insert(0, str(Path(os.environ.get("STUDYLEDGER_TEST_ROOT", Path(__file__).resolve().parents[2] / "environment")).resolve()))
from app import BackfillJob, CutoverController, Database, LegacyStore, OutboxWriter, ShardStore, seed_database
errs = []
with tempfile.TemporaryDirectory() as d:
    db = Database(os.path.join(d, "t.db")); seed_database(db)
    ss = ShardStore(db); ob = OutboxWriter(db); ls = LegacyStore(db, ob, ss); bf = BackfillJob(db, ss); cc = CutoverController(db, ss, bf)
    cc.transition_stage("dual_write")
    ts = [threading.Thread(target=lambda i=i: ls.write_record(f"r{i}", f"s{i}", "C", "q", 80.0)) for i in range(12)]
    for t in ts: t.start()
    for t in ts: t.join()
    if any(ss.get_record(f"r{i}", f"s{i}") is None for i in range(12)): errs.append("missing dual-write shard row")
    db.close()
print(json.dumps({"checkpoint": "m2", "passed": not errs, "errors": errs}))
sys.exit(0 if not errs else 1)
