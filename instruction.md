# StudyLedger — Zero-Downtime EdTech Sharded Migration Specification

You are upgrading **StudyLedger**, a 5-module Python/SQLite learning-progress and question-bank backend under `app/`. Execute an expand-contract migration from single-table synchronous writes (`legacy_records`) to 4-shard event-driven dual-writes (`shard_0_records`..`shard_3_records` + `outbox_events`) while preserving all baseline v1 table names, legacy read API contracts, and zero-loss rollback safety.

---

## 0. Database Migration (`app/db.py`)

- Record `"v2_studyledger_sharded_migration"` in `schema_migrations` alongside `"v1_baseline"`.
- Keep `Database.transaction()` using `BEGIN IMMEDIATE` under `self._lock` for atomic multi-table writes and rollback on error.

## 1. Balanced Shard Store & Tombstone Safety (`app/shard_store.py`)

- `shard_for_student(student_id: str) -> int`:
  - Deterministic balanced hash: `int(hashlib.sha256(student_id.encode("utf-8")).hexdigest(), 16) % 4` (must distribute across all 4 shards `0..3`, never constant `0`).
- `table_for_shard(shard_id: int) -> str`: returns `f"shard_{shard_id}_records"` (validates `0 <= shard_id < 4`).
- `upsert_record(record: dict, conn=None) -> dict`:
  - Required fields: `record_id`, `student_id`, `course_id`, `record_type`, `score`, `version`, `is_deleted`, `updated_at`.
  - Compute `shard_id = shard_for_student(student_id)`.
  - **Idempotency & monotonic version / tombstone guard**:
    - If a row with the same `record_id` already exists in that shard:
      - If incoming `version < existing.version`: **skip** and return `{"applied": False, "reason": "stale_version", "shard_id": shard_id}`.
      - If `existing.is_deleted == 1` and incoming `is_deleted == 0` and incoming `version <= existing.version`: **never resurrect** the deleted item — skip and return `{"applied": False, "reason": "tombstone_protected", "shard_id": shard_id}`.
      - If incoming `version == existing.version` and `existing.is_deleted == incoming.is_deleted` and `existing.score == incoming.score`: skip idempotently (`{"applied": False, "reason": "duplicate", "shard_id": shard_id}`).
    - Otherwise `INSERT OR REPLACE` inside `conn` (or `db.transaction()`) and return `{"applied": True, "reason": "upserted", "shard_id": shard_id}`.
- `get_record(record_id: str, student_id: str) -> dict | None`: reads from the computed shard table.
- `get_student_records(student_id: str, include_deleted: bool = False) -> list[dict]`: returns records from that student's shard sorted by `record_id ASC`.
- `shard_distribution() -> dict[int, int]`: returns `{0: n0, 1: n1, 2: n2, 3: n3}` row counts across all 4 shard tables.
- `all_shard_records() -> dict[str, dict]`: returns `{record_id: row_dict}` across all 4 shards.

## 2. Transactional Outbox & Dual-Write (`app/outbox_writer.py`, `app/legacy_store.py`)

- `OutboxWriter.emit(event_type: str, record: dict, conn=None) -> dict`:
  - Inserts into `outbox_events` (`event_type`, `record_id`, `student_id`, `payload_json`, `status='pending'`, `created_at`) using `conn` (mandatory atomicity when called from `LegacyStore`) or `db.transaction()`.
- `OutboxWriter.dispatch_pending(shard_store) -> dict`:
  - Inside `db.transaction()`, reads all `status='pending'` events ordered by `event_id ASC`, applies each payload via `shard_store.upsert_record(payload, conn=conn)`, marks `status='dispatched'` and `dispatched_at`, and returns `{"dispatched": D, "applied": A, "skipped": S}`.
- `LegacyStore.write_record(record_id, student_id, course_id, record_type, score, is_deleted=False, updated_at=None) -> dict`:
  - Reads current `stage` from `cutover_state` (`id = 1`; defaults to `"dual_write"` if seeded).
  - Inside **one single `db.transaction()`**:
    - Increments `version` (`existing.version + 1` if exists, else `1`).
    - When `stage == "shard_primary"`: writes to shard via `shard_store.upsert_record(..., conn=conn)` **and** reverse-syncs `legacy_records` + emits outbox event marked `'dispatched'` so a subsequent rollback never loses in-flight writes.
    - When `stage in ("legacy_only", "dual_write", "shadow_read", "canary")`: writes `legacy_records` **and** emits `outbox_events` (`status='pending'`, event type `'record_upserted'` or `'record_deleted'`) in the same transaction; if `stage != "legacy_only"` and `outbox_writer` is wired with `shard_store`, immediately dispatches or keeps consistent with `stage` (when `stage` is `"dual_write"`, `"shadow_read"`, or `"canary"`, also upsert into `shard_store` inside the same transaction and mark outbox `'dispatched'` so shards stay strongly consistent; if an injected failure rolls back the transaction, **neither** `legacy_records` **nor** `outbox_events` **nor** shard is written).
- `LegacyStore.soft_delete(record_id, updated_at=None) -> bool`:
  - Atomically marks `is_deleted=1`, bumps `version`, emits `'record_deleted'` outbox event, and propagates tombstone to shard when dual-writing / shard-primary. Returns `True` if record existed and changed.
- `LegacyStore.get_student_progress(student_id) -> list[dict]`:
  - **Backward-compatible v1 API contract**: returns active (`is_deleted=0`) dicts containing keys `record_id`, `student_id`, `course_id`, `record_type`, `score`, `version`, `updated_at` sorted by `record_id ASC`.

## 3. Resumable UTC Backfill & Parity Reconciler (`app/backfill_job.py`)

- Parse timestamps cleanly to UTC (`naive` treated as UTC, `Z` as `+00:00`, explicit offsets like `+08:00` or `-05:00` converted accurately to UTC).
- `run_backfill_chunk(job_name="edtech_v2", batch_size=5, cutoff_iso=None) -> dict`:
  - Reads checkpoint `last_record_id` from `backfill_checkpoints` (defaults to `""`).
  - Queries `legacy_records` with `record_id > last_record_id` ordered by `record_id ASC`, filtering rows where `cutoff_iso is None` or `to_utc(row.updated_at) <= to_utc(cutoff_iso)`, taking up to `batch_size` rows.
  - Inside `db.transaction()`: upserts each eligible row into `shard_store` (preserving `is_deleted` tombstones!), advances checkpoint **monotonically** (never regresses `last_record_id` to a smaller key!), and returns `{"processed": P, "applied": A, "skipped": S, "checkpoint": new_last_id, "done": bool}`.
- `set_checkpoint_safe(job_name: str, candidate_id: str) -> str`:
  - Persists `candidate_id` **only** if `candidate_id > current_last_record_id` (prevents accidental checkpoint overwrite/regression). Returns the active checkpoint.
- `reconcile_all() -> dict`:
  - Compares every row in `legacy_records` (including `is_deleted=1` tombstones) against `shard_store.all_shard_records()`.
  - Returns `{"total_legacy": N, "matched": M, "missing_in_shard": [...], "value_mismatches": [...], "tombstone_mismatches": [...], "extra_in_shard": [...], "parity_ok": bool}` where `parity_ok` is `True` iff all four mismatch/missing/extra lists are empty.

## 4. Gated Cutover, Shadow Read, Canary Router, Zero-Loss Rollback & Hash-Chained Audit (`app/cutover_ctl.py`)

- Valid stages: `("legacy_only", "dual_write", "shadow_read", "canary", "shard_primary")`.
- Hash-chained `cutover_audit` table (`seq`, `event_type`, `actor`, `from_stage`, `to_stage`, `reason`, `payload_json`, `prev_hash`, `entry_hash`, `created_at`):
  - Genesis `prev_hash` is `"0" * 64`.
  - `payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))`.
  - `entry_hash = sha256(f"{seq}|{event_type}|{actor}|{from_stage}|{to_stage}|{reason}|{payload_json}|{prev_hash}|{created_at}")`.
- `transition_stage(new_stage: str, actor: str = "ops", reason: str = "", canary_pct: int | None = None) -> dict`:
  - Reject unknown stage or `canary_pct` outside `[0, 100]` with `ValueError`.
  - **Reconciler gate**: before entering `"canary"` or `"shard_primary"`, call `backfill_job.reconcile_all()`; if `not report["parity_ok"]`, **raise `ValueError`** and do not mutate stage.
  - Inside `db.transaction()`, update `cutover_state` and append a hash-chained `"stage_transition"` row to `cutover_audit`.
- `shadow_read(student_id: str) -> dict`:
  - Reads active records from `legacy_records` and `shard_store.get_student_records(student_id, include_deleted=False)` and returns `{"student_id": student_id, "parity_ok": bool, "legacy_count": L, "shard_count": S, "diffs": [...]}`.
- `route_read(student_id: str) -> tuple[str, list[dict]]`:
  - Deterministic routing based on `stage`:
    - `"legacy_only"` / `"dual_write"` / `"shadow_read"` → `("legacy", legacy_records)`
    - `"shard_primary"` → `("shard", shard_records)`
    - `"canary"` → bucket `int(sha256(student_id).hexdigest(), 16) % 100 < canary_pct` routes to `"shard"`, else `"legacy"`.
- `rollback(actor: str = "ops", reason: str = "rollback") -> dict`:
  - Inside `db.transaction()`, runs `reconcile_all()` (syncing any shard-only record back to `legacy_records` if present so zero writes are lost), sets `stage = "dual_write"` and `canary_pct = 0`, appends hash-chained `"cutover_rollback"` row to `cutover_audit`, and returns `{"stage": "dual_write", "preserved_records": count}`.
- `verify_audit_chain() -> dict`:
  - Returns `{"valid": True, "count": N, "broken_seq": None, "reason": None}` or `{"valid": False, "count": N, "broken_seq": seq, "reason": "prev_hash_mismatch" | "entry_hash_mismatch"}`.
