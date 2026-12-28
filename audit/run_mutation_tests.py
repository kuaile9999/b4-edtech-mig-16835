#!/usr/bin/env python3
"""12 semantic mutant validator for StudyLedger (b4_edtech_mig_16835)."""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

PKG_ROOT = Path(__file__).resolve().parent.parent
ENV_APP = PKG_ROOT / "environment" / "app"
REF_APP = PKG_ROOT / "solution" / "ref_app"
TESTS_DIR = PKG_ROOT / "tests"
OUT_PATH = PKG_ROOT / "audit" / "mutation_report.json"

MUTANTS = [
    ("M01", "legacy_store.py", "Skip outbox emit on legacy write",
     'if self.outbox_writer is not None:\n                        self.outbox_writer.emit(ev_type, rec, conn=conn, status="pending")',
     'pass'),
    ("M02", "shard_store.py", "Resurrect deleted tombstone on replay",
     'if ex_del == 1 and in_del == 0 and in_ver <= ex_ver:', 'if False:'),
    ("M03", "shard_store.py", "Accept stale lower version overwrite",
     'if in_ver < ex_ver:', 'if False:'),
    ("M04", "shard_store.py", "Break balanced shard hash (constant 0)",
     'return int(hashlib.sha256(student_id.encode("utf-8")).hexdigest(), 16) % 4', 'return 0'),
    ("M05", "backfill_job.py", "Allow checkpoint regression",
     'if candidate_id > current:', 'if True:'),
    ("M06", "backfill_job.py", "Ignore UTC timezone cutoff filtering",
     'if cutoff_dt is None or parse_utc(r["updated_at"]) <= cutoff_dt', 'if True'),
    ("M07", "backfill_job.py", "Ignore tombstone mismatch in reconciler",
     'if int(lrow["is_deleted"]) != int(srow["is_deleted"]):', 'if False:'),
    ("M08", "backfill_job.py", "Ignore value mismatch in reconciler",
     'or float(lrow["score"]) != float(srow["score"])', ''),
    ("M09", "cutover_ctl.py", "Bypass reconciler gate before shard_primary",
     'if not report["parity_ok"]:', 'if False:'),
    ("M10", "cutover_ctl.py", "Skip reverse sync of shard-only records on rollback",
     'if lrow is None or int(srec["version"]) > int(lrow["version"]):', 'if False:'),
    ("M11", "cutover_ctl.py", "Ignore prev_hash break in cutover audit chain",
     'if r["prev_hash"] != expected_prev:', 'if False:'),
    ("M12", "cutover_ctl.py", "Ignore entry_hash tamper in cutover audit chain",
     'if r["entry_hash"] != recomputed:', 'if False:'),
]


def run_suite(test_root: Path) -> tuple[int, list[str]]:
    env = os.environ.copy()
    env["STUDYLEDGER_TEST_ROOT"] = str(test_root)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    p = subprocess.run(
        [sys.executable, "-B", "-m", "unittest", "discover", "-s", str(TESTS_DIR), "-v"],
        env=env, capture_output=True, text=True,
    )
    out = p.stdout + "\n" + p.stderr
    killers = re.findall(r"^(?:FAIL|ERROR): (test_\S+)", out, flags=re.M)
    return p.returncode, sorted(set(killers))


def main() -> int:
    started = datetime.now(timezone.utc).isoformat()
    results = []
    for mid, fname, desc, target, repl in MUTANTS:
        with tempfile.TemporaryDirectory() as tmp:
            app_dir = Path(tmp) / "app"
            shutil.copytree(ENV_APP, app_dir)
            for f in REF_APP.glob("*.py"):
                shutil.copy2(f, app_dir / f.name)
            fpath = app_dir / fname
            src = fpath.read_text(encoding="utf-8")
            assert target in src, f"Mutant {mid} target not found in {fname}"
            fpath.write_text(src.replace(target, repl, 1), encoding="utf-8")
            t0 = time.monotonic()
            rc, killers = run_suite(Path(tmp))
            dt_ms = round((time.monotonic() - t0) * 1000)
            status = "KILLED" if rc != 0 else "SURVIVED"
            results.append({"mutant_id": mid, "file": fname, "description": desc, "status": status, "exit_code": rc, "duration_ms": dt_ms, "killing_tests": killers})
            print(f"{mid} ({fname}): {status} ({dt_ms}ms) -> {killers[:3]}")
    finished = datetime.now(timezone.utc).isoformat()
    killed = sum(1 for r in results if r["status"] == "KILLED")
    report = {"started_at": started, "finished_at": finished, "total_mutants": len(results), "killed": killed, "survived": len(results) - killed, "kill_rate_pct": round(killed * 100.0 / len(results), 1), "mutants": results}
    OUT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"MUTATION SUMMARY: {killed}/{len(results)} KILLED ({report['kill_rate_pct']}%)")
    return 0 if killed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
