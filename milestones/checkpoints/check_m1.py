import json, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(os.environ.get("STUDYLEDGER_TEST_ROOT", Path(__file__).resolve().parents[2] / "environment")).resolve()))
from app import Database, ShardStore, seed_database
errs = []
with tempfile.TemporaryDirectory() as d:
    db = Database(os.path.join(d, "t.db")); seed_database(db); ss = ShardStore(db)
    if len({ss.shard_for_student(f"s-{i}") for i in range(40)}) != 4: errs.append("unbalanced shards")
    tomb = {"record_id": "x1", "student_id": "s-1", "course_id": "C", "record_type": "q", "score": 1.0, "version": 2, "is_deleted": 1, "updated_at": "2026-05-01T00:00:00Z"}
    ss.upsert_record(tomb)
    if ss.upsert_record({**tomb, "is_deleted": 0})["applied"]: errs.append("tombstone resurrected")
    db.close()
print(json.dumps({"checkpoint": "m1", "passed": not errs, "errors": errs}))
sys.exit(0 if not errs else 1)
