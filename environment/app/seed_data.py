"""Deterministic synthetic fixtures for StudyLedger (16 records across 8 students)."""
from __future__ import annotations

from .db import Database

SEED_RECORDS = [
    ("rec-001", "stu-01", "MATH101", "progress", 80.0, 1, 0, "2026-05-01T10:00:00Z"),
    ("rec-002", "stu-01", "PHYS101", "quiz", 92.5, 1, 0, "2026-05-01T18:00:00+08:00"),
    ("rec-003", "stu-02", "MATH101", "progress", 65.0, 1, 0, "2026-05-02T09:00:00Z"),
    ("rec-004", "stu-02", "CS101", "quiz", 88.0, 2, 1, "2026-05-02T12:00:00Z"),
    ("rec-005", "stu-03", "CS101", "progress", 100.0, 1, 0, "2026-05-03T07:00:00-05:00"),
    ("rec-006", "stu-03", "HIST101", "quiz", 74.0, 1, 0, "2026-05-03T15:00:00Z"),
    ("rec-007", "stu-04", "MATH101", "progress", 50.0, 1, 0, "2026-05-04T08:00:00Z"),
    ("rec-008", "stu-04", "BIO101", "quiz", 91.0, 1, 0, "2026-05-04T20:00:00+08:00"),
    ("rec-009", "stu-05", "CS101", "progress", 77.5, 1, 0, "2026-05-05T10:00:00Z"),
    ("rec-010", "stu-05", "PHYS101", "quiz", 85.0, 2, 1, "2026-05-05T14:00:00Z"),
    ("rec-011", "stu-06", "HIST101", "progress", 60.0, 1, 0, "2026-05-06T11:00:00Z"),
    ("rec-012", "stu-06", "BIO101", "quiz", 95.0, 1, 0, "2026-05-06T16:30:00Z"),
    ("rec-013", "stu-07", "MATH101", "progress", 40.0, 1, 0, "2026-05-07T06:00:00-05:00"),
    ("rec-014", "stu-07", "CS101", "quiz", 79.0, 1, 0, "2026-05-07T19:00:00Z"),
    ("rec-015", "stu-08", "PHYS101", "progress", 100.0, 1, 0, "2026-05-08T10:00:00Z"),
    ("rec-016", "stu-08", "BIO101", "quiz", 83.0, 1, 0, "2026-05-08T12:00:00+00:00"),
]


def seed_database(db: Database) -> dict:
    with db.transaction() as conn:
        for row in SEED_RECORDS:
            conn.execute(
                """INSERT OR IGNORE INTO legacy_records
                   (record_id, student_id, course_id, record_type, score, version, is_deleted, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                row,
            )
    return {"legacy_records": len(SEED_RECORDS), "students": 8, "tombstones": 2}
