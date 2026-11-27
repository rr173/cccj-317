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
    released_at TEXT
);

CREATE TABLE IF NOT EXISTS operations (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    resource_name TEXT NOT NULL,
    position INTEGER NOT NULL,
    compensatable INTEGER NOT NULL DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT,
    operation_id TEXT,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_batch ON events(batch_id, id);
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
    conn.commit()
