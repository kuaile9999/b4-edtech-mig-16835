# Milestone Breakdown & Dependency Graph (`b4_edtech_mig_16835`)

```mermaid
flowchart TD
    M0["Baseline v1: Single-table StudyLedger (legacy writes only)"] --> M1["M1: Balanced Sharding & Tombstone-Safe Upsert (shard_store.py)"]
    M1 --> M2["M2: Atomic Transactional Outbox & Dual-Write (outbox_writer.py + legacy_store.py)"]
    M2 --> M3["M3: Resumable UTC Backfill & Parity Reconciler (backfill_job.py)"]
    M3 --> M4["M4: Gated Cutover, Shadow Read & Canary Router (cutover_ctl.py)"]
    M4 --> M5["M5: Hash-Chained Cutover Audit & Zero-Loss Rollback (db.py + cutover_ctl.py)"]
```

| Milestone | Scope | Depends On | Checkpoint | Target Criteria |
| :--- | :--- | :--- | :--- | :--- |
| **M1** | SHA-256 mod-4 shard hash, monotonic version upsert, tombstone protection | Baseline | `milestones/checkpoints/check_m1.py` | Balanced distribution; stale replay never resurrects deleted item |
| **M2** | Atomic `BEGIN IMMEDIATE` dual-write into `legacy_records` + `outbox_events` + dispatch | M1 | `milestones/checkpoints/check_m2.py` | Zero missing outbox events; 12-thread safe; v1 read parity |
| **M3** | UTC-normalized cutoff chunked backfill, monotonic checkpoint, `reconcile_all` | M2 | `milestones/checkpoints/check_m3.py` | Zero dup rows on rerun; checkpoint never regresses; exact parity |
| **M4** | Stage transition gate (`parity_ok`), `shadow_read`, deterministic `route_read` | M3 | `milestones/checkpoints/check_m4.py` | Unreconciled cutover blocked; shadow detects diffs |
| **M5** | Hash-chained `cutover_audit` + zero-loss `rollback` preserving in-flight writes | M4 | `milestones/checkpoints/check_m5.py` | Tamper detected; rollback keeps shard-primary writes intact |
