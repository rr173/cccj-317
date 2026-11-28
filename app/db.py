"""SQLite connection and schema management."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Optional

DEFAULT_DB_PATH = os.environ.get("RELEASE_SERVICE_DB", "release_service.sqlite3")


def resolve_database_path(path: Optional[str | Path] = None) -> str:
    value = str(path or os.environ.get("RELEASE_SERVICE_DB") or os.environ.get("DATABASE_URL") or DEFAULT_DB_PATH)
    if value.startswith("sqlite+"):
        # e.g. sqlite+pysqlite:///./state.db
        value = value.split("://", 1)[1]
        if not value.startswith("/"):
            value = value
    if value.startswith("sqlite:///"):
        value = value[len("sqlite:///") :]
    elif value.startswith("sqlite://"):
        value = value[len("sqlite://") :]
    if value == "":
        value = ":memory:"
    return value


SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY,
    name TEXT,
    status TEXT NOT NULL,
    auto_complete INTEGER NOT NULL DEFAULT 1,
    closure_kind TEXT,
    terminate_reason TEXT,
    requested_by TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT,
    released_at TEXT,
    oncall_group TEXT
);

CREATE TABLE IF NOT EXISTS operations (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    resource_name TEXT NOT NULL,
    position INTEGER NOT NULL,
    compensatable INTEGER NOT NULL DEFAULT 0,
    artifact_version TEXT,
    forward_status TEXT NOT NULL,
    compensation_status TEXT NOT NULL,
    disposition_reason TEXT,
    restored_by TEXT,
    restore_note TEXT,
    restored_at TEXT,
    residual_acceptance_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(batch_id, name),
    UNIQUE(batch_id, resource_name)
);

CREATE TABLE IF NOT EXISTS operation_dependencies (
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    prerequisite_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    PRIMARY KEY (operation_id, prerequisite_id)
);

CREATE INDEX IF NOT EXISTS idx_dependencies_prerequisite
    ON operation_dependencies(prerequisite_id);

CREATE TABLE IF NOT EXISTS operation_attempts (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    attempt_no INTEGER NOT NULL,
    executor_ref TEXT,
    status TEXT NOT NULL,
    outcome TEXT,
    message TEXT,
    created_at TEXT NOT NULL,
    reported_at TEXT,
    UNIQUE(operation_id, attempt_no)
);

CREATE INDEX IF NOT EXISTS idx_forward_attempts_batch
    ON operation_attempts(batch_id);

CREATE TABLE IF NOT EXISTS compensation_attempts (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    attempt_no INTEGER NOT NULL,
    executor_ref TEXT,
    status TEXT NOT NULL,
    outcome TEXT,
    message TEXT,
    created_at TEXT NOT NULL,
    reported_at TEXT,
    UNIQUE(operation_id, attempt_no)
);

CREATE INDEX IF NOT EXISTS idx_comp_attempts_batch
    ON compensation_attempts(batch_id);

CREATE TABLE IF NOT EXISTS resource_locks (
    resource_name TEXT NOT NULL,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    released_at TEXT,
    PRIMARY KEY (resource_name, batch_id, operation_id)
);

-- At most one unreleased lock per resource.
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_resource_lock
    ON resource_locks(resource_name)
    WHERE released_at IS NULL;

CREATE TABLE IF NOT EXISTS residual_acceptances (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    root_operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    accepted_by TEXT,
    note TEXT,
    included_operation_ids TEXT NOT NULL,
    created_at TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- Release reservations (maintenance windows)
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS oncall_groups (
    name TEXT PRIMARY KEY,
    max_concurrent_reservations INTEGER NOT NULL,
    max_concurrent_runs INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- ``start_at``/``end_at`` are inclusive start / exclusive end as Unix minutes.
CREATE TABLE IF NOT EXISTS duty_windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    group_name TEXT NOT NULL REFERENCES oncall_groups(name) ON DELETE CASCADE,
    kind TEXT NOT NULL,             -- ONCE | WEEKLY
    start_at INTEGER,               -- ONCE only
    end_at INTEGER,                 -- ONCE only
    weekdays TEXT,                  -- WEEKLY: JSON list, Monday=0
    start_clock INTEGER,            -- WEEKLY: minutes after 00:00 UTC
    end_clock INTEGER,              -- WEEKLY: may be <= start_clock (overnight)
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_duty_windows_group ON duty_windows(group_name);

-- Every row is an immutable calendar entry.  A reservation holds at most one
-- ACTIVE row; supersede/cancel/expiry/consume flip the old row's state and a
-- later row carries the new ``version``.  Historic windows therefore remain
-- auditable without a mutable "current" pointer.
CREATE TABLE IF NOT EXISTS batch_reservations (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    oncall_group TEXT NOT NULL REFERENCES oncall_groups(name),
    status TEXT NOT NULL,           -- ACTIVE | SUPERSEDED | CANCELLED | EXPIRED | CONSUMED
    version INTEGER NOT NULL,
    requested_start INTEGER NOT NULL,
    requested_end INTEGER NOT NULL,
    duration_minutes INTEGER NOT NULL,
    start_at INTEGER NOT NULL,
    end_at INTEGER NOT NULL,
    start_iso TEXT NOT NULL,
    end_iso TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    ended_at TEXT,
    ended_reason TEXT,
    UNIQUE(batch_id, version)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_reservation
    ON batch_reservations(batch_id)
    WHERE status = 'ACTIVE';

CREATE INDEX IF NOT EXISTS idx_reservations_window
    ON batch_reservations(oncall_group, start_at, end_at);

-- The reservation calendar covers every resource in the batch.
CREATE TABLE IF NOT EXISTS reservation_resources (
    reservation_id TEXT NOT NULL REFERENCES batch_reservations(id) ON DELETE CASCADE,
    resource_name TEXT NOT NULL,
    PRIMARY KEY (reservation_id, resource_name)
);

CREATE INDEX IF NOT EXISTS idx_reservation_resources_name
    ON reservation_resources(resource_name);

-- A batch gets its actual runtime slot once, at its first successful forward
-- claim inside the reserved window.
CREATE TABLE IF NOT EXISTS run_slots (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    oncall_group TEXT NOT NULL REFERENCES oncall_groups(name),
    reservation_id TEXT NOT NULL REFERENCES batch_reservations(id),
    acquired_at TEXT NOT NULL,
    released_at TEXT,
    release_reason TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_one_run_slot
    ON run_slots(batch_id)
    WHERE released_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_run_slots_group
    ON run_slots(oncall_group, released_at);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT,
    operation_id TEXT,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_batch ON events(batch_id, id);

-- ---------------------------------------------------------------------
-- Artifact catalog, retirement and simulated reclamation
-- ---------------------------------------------------------------------
-- ``version_id`` is the primary key and is never reused, not even after the
-- version has been retired and reclaimed.  A version's direct artifact
-- dependencies are frozen at registration time.

CREATE TABLE IF NOT EXISTS artifacts (
    version_id TEXT PRIMARY KEY,
    name TEXT,
    retired_at TEXT,
    retired_by TEXT,
    retirement_note TEXT,
    reclaimed_at TEXT,
    reclaimed_by TEXT,
    reclaim_note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS artifact_dependencies (
    version_id TEXT NOT NULL REFERENCES artifacts(version_id),
    depends_on_version_id TEXT NOT NULL REFERENCES artifacts(version_id),
    created_at TEXT NOT NULL,
    PRIMARY KEY (version_id, depends_on_version_id)
);

CREATE INDEX IF NOT EXISTS idx_artifact_dependencies_dep
    ON artifact_dependencies(depends_on_version_id);

-- One row per accepted simulated reclaim.  Rows are never deleted, so the
-- catalog keeps an audit trail even though no real artifact store is touched.
CREATE TABLE IF NOT EXISTS artifact_reclamations (
    id TEXT PRIMARY KEY,
    version_id TEXT NOT NULL REFERENCES artifacts(version_id),
    reclaimed_by TEXT,
    note TEXT,
    reclaimed_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifact_reclamations_version
    ON artifact_reclamations(version_id);

-- Protection is derived from live batch/attempt state; this table only records
-- which artifact version a claim took a usage right to, so reports and
-- rollbacks keep working after retirement.  ``target_version_id`` is the
-- version the operation intended to install; ``original_version_id`` is the
-- resource's most recently confirmed effective version at claim time.
CREATE TABLE IF NOT EXISTS artifact_claims (
    attempt_id TEXT PRIMARY KEY REFERENCES operation_attempts(id),
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
    target_version_id TEXT NOT NULL REFERENCES artifacts(version_id),
    original_version_id TEXT REFERENCES artifacts(version_id),
    claimed_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifact_claims_batch
    ON artifact_claims(batch_id);

CREATE INDEX IF NOT EXISTS idx_artifact_claims_target
    ON artifact_claims(target_version_id);

CREATE INDEX IF NOT EXISTS idx_artifact_claims_original
    ON artifact_claims(original_version_id);

-- ---------------------------------------------------------------------
-- Staged rollout plans (canary/phased rollout across existing batches)
-- ---------------------------------------------------------------------
-- A rollout plan orders a set of not-yet-claimed, unfinished batches into
-- stages.  Starting a plan binds every member batch exclusively to it and
-- reserves every resource the plan touches (resource_locks rows in
-- PLAN_RESERVED state share the same partial unique index as real HELD locks,
-- so no other batch can claim them while a plan is open).

CREATE TABLE IF NOT EXISTS rollout_plans (
    id TEXT PRIMARY KEY,
    name TEXT,
    status TEXT NOT NULL,             -- ACTIVE | ROLLING_BACK | SUCCEEDED | CLOSED_CLEAN | CLOSED_RESIDUAL
    closure_kind TEXT,
    terminate_reason TEXT,
    requested_by TEXT,
    created_by TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    closed_at TEXT
);

CREATE TABLE IF NOT EXISTS rollout_stages (
    id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL REFERENCES rollout_plans(id) ON DELETE CASCADE,
    stage_no INTEGER NOT NULL,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    status TEXT NOT NULL,             -- PENDING | ACTIVE | AWAITING_HEALTH | PASSED | FAILED | ROLLING_BACK | SKIPPED | DISPOSED_CLEAN | DISPOSED_RESIDUAL
    health_verdict TEXT,              -- PASS | FAIL (recorded once)
    health_reason TEXT,
    health_decided_by TEXT,
    health_decided_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(plan_id, stage_no),
    UNIQUE(batch_id)
);

CREATE INDEX IF NOT EXISTS idx_rollout_stages_plan
    ON rollout_stages(plan_id, stage_no);

CREATE TABLE IF NOT EXISTS rollout_plan_resources (
    plan_id TEXT NOT NULL REFERENCES rollout_plans(id) ON DELETE CASCADE,
    resource_name TEXT NOT NULL,
    stage_no INTEGER NOT NULL,
    batch_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    PRIMARY KEY (plan_id, resource_name)
);

CREATE INDEX IF NOT EXISTS idx_rollout_plan_resources_name
    ON rollout_plan_resources(resource_name);
"""


def connect(db_path: Optional[str | Path] = None) -> sqlite3.Connection:
    path = resolve_database_path(db_path)
    if path != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    if path != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    _migrate(conn)
    conn.commit()


# Columns added after the first release.  CREATE TABLE IF NOT EXISTS does not
# alter an existing table, so an older database file needs these migrations.
_ADDED_COLUMNS = {
    "batches": {
        "oncall_group": "TEXT",
    },
    "operations": {
        # NULL means the operation was created without pinning an artifact
        # version; such operations never change any artifact state.
        "artifact_version": "TEXT",
    },
    "events": {
        # Plan-level audit events carry the rollout plan id while batch_id
        # stays NULL; batch-level events keep the existing columns.
        "plan_id": "TEXT",
    },
}


def _migrate(conn: sqlite3.Connection) -> None:
    for table, columns in _ADDED_COLUMNS.items():
        existing = {
            row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        for column, decl in columns.items():
            if column not in existing:
                try:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
                except sqlite3.OperationalError:
                    # Another process may have migrated concurrently.
                    pass
