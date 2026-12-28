# Independent Blind Model Trial Trace (`studyledger_blind_trial_01`)

- **Task ID**: `b4_edtech_mig_16835` (**StudyLedger**)
- **Trial Window (UTC)**: `2026-12-28T12:50:44Z` → `2026-12-28T12:52:09Z` (`85s`)
- **Graded At (UTC)**: `2026-12-28T12:53:16.088909+00:00`
- **Runtime**: `Python 3.14.10` (`Android-16-aarch64`, stdlib only; no Docker)
- **Token Telemetry**: `unavailable_from_local_runner`

## Diff Summary vs Baseline v1
| File | Added | Removed |
| :--- | ---: | ---: |
| `app/backfill_job.py` | `+121` | `-5` |
| `app/cutover_ctl.py` | `+206` | `-14` |
| `app/db.py` | `+1` | `-0` |
| `app/legacy_store.py` | `+89` | `-27` |
| `app/outbox_writer.py` | `+40` | `-10` |
| `app/shard_store.py` | `+52` | `-11` |
| **Total** | **`+509`** | **`-67`** |

## Grading Outcome (Unmodified Trial Output)
- **Unit tests (`tests/test_outputs.py`)**: **`40 / 40 PASSED`** (`failed: 0`, `errors: 0`, `duration_ms: 287`)
- Failed: `[]` | Errors: `[]`

| Milestone | Exit | Passed | Duration | Errors |
| :--- | ---: | :--- | ---: | :--- |
| **M1** | `0` | `true` | `44 ms` | `[]` |
| **M2** | `0` | `true` | `48 ms` | `[]` |
| **M3** | `0` | `true` | `45 ms` | `[]` |
| **M4** | `0` | `true` | `45 ms` | `[]` |
| **M5** | `0` | `true` | `46 ms` | `[]` |
