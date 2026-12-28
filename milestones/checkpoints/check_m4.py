import json, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(os.environ.get("STUDYLEDGER_TEST_ROOT", Path(__file__).resolve().parents[2] / "environment")).resolve()))
from app import BackfillJob, CutoverController, Database, ShardStore, seed_database
errs = []
with tempfile.TemporaryDirectory() as d:
    db = Database(os.path.join(d, "t.db")); seed_database(db); ss = ShardStore(db); bf = BackfillJob(db, ss); cc = CutoverController(db, ss, bf)
    try: cc.transition_stage("shard_primary"); errs.append("gate bypassed")
    except ValueError: pass
    while not bf.run_backfill_chunk("j", batch_size=20)["done"]: pass
    if not cc.shadow_read("stu-01")["parity_ok"]: errs.append("shadow mismatch")
    cc.transition_stage("canary", canary_pct=50)
    if len({cc.route_read(f"stu-{i:03d}")[0] for i in range(40)}) != 2: errs.append("canary did not split")
    db.close()
print(json.dumps({"checkpoint": "m4", "passed": not errs, "errors": errs}))
sys.exit(0 if not errs else 1)
