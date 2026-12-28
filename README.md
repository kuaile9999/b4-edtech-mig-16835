# StudyLedger — Zero-Downtime EdTech Sharded Migration (`b4_edtech_mig_16835`)

Original Harbor-format benchmark task for **ClawHunt Order `#16835`** (`B4 大规模迁移与升级·在线教育·困难·#07823`): expand-contract migration of learning-progress and question-bank records from single-table synchronous writes (`legacy_records`) to 4-shard event-driven dual-writes (`shard_0_records..shard_3_records` + `outbox_events`), with resumable UTC-cutoff backfill, parity reconciliation, shadow reads, canary routing, hash-chained cutover audit, and zero-loss rollback.

## Acceptance Criteria Mapping (AC 1–6)

| AC | Requirement | Files |
| :--- | :--- | :--- |
| **AC 1** | Reproducible Harbor package (spec, env, ref, tests) | `task.toml`, `instruction.md`, `environment/`, `solution/`, `tests/test_outputs.py` |
| **AC 2** | Reference passes; empty/baseline fails | `audit/reference_test.log` (40/40 OK), `audit/baseline_test.log` |
| **AC 3** | Mutation testing validation | `audit/run_mutation_tests.py`, `audit/mutation_report.json` (12/12 killed) |
| **AC 4** | Milestones, DAG & checkpoints | `milestones/dependency_graph.md`, `milestones/checkpoints/check_m1..m5.py`, `milestones/run_metrics.json` |
| **AC 5** | Blind model trial & anti-cheat audit | `audit/model_trial_trace.md`, `audit/model_trial_grade.json`, `audit/verify_anticheat.py`, `audit/anticheat_report.json` |
| **AC 6** | Provenance & AI-training license | `LICENSE_AND_PROVENANCE.md`, `SHA256SUMS.txt` |

## One-Command Verification

```bash
# 1. Verify file integrity
sha256sum -c SHA256SUMS.txt

# 2. Confirm unsolved baseline v1 fails target migration tests
STUDYLEDGER_TEST_ROOT="$PWD/environment" python3 -B -m unittest discover -s tests -v

# 3. Apply reference solution to a clean temp copy and verify 40/40 pass
TMP="$(mktemp -d)" && cp -r environment/app "$TMP/app" && bash solution/solve.sh "$TMP/app" && STUDYLEDGER_TEST_ROOT="$TMP" python3 -B -m unittest discover -s tests -v && rm -rf "$TMP"

# 4. Re-run 12-mutant validation and anti-cheat audit
python3 -B audit/run_mutation_tests.py
python3 -B audit/verify_anticheat.py
```

See `audit/ENVIRONMENT_NOTE.md` for honest host runtime disclosure (Android ARM64 `Python 3.14.10`; `Dockerfile` pins `python:3.11.11-slim`).
