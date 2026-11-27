"""Core state transitions and SQLite persistence for release batches."""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from .db import connect, init_db, resolve_database_path
from .models import (
    AcceptResidualRequest,
    BatchCreate,
    ClaimRequest,
    ManualActionRequest,
    ReportRequest,
    TerminateRequest,
)

# Batch states
ACTIVE = "ACTIVE"
ROLLING_BACK = "ROLLING_BACK"
COMPLETED = "COMPLETED"
CLOSED_CLEAN = "CLOSED_CLEAN"
CLOSED_RESIDUAL = "CLOSED_RESIDUAL"
TERMINAL_BATCH_STATUSES = {COMPLETED, CLOSED_CLEAN, CLOSED_RESIDUAL}

# Forward operation states
PENDING = "PENDING"
CLAIMED = "CLAIMED"
SUCCEEDED = "SUCCEEDED"
NOT_EXECUTED = "NOT_EXECUTED"
UNKNOWN = "UNKNOWN"

# Compensation states
COMP_NOT_STARTED = "NOT_STARTED"
COMP_PENDING = "PENDING"
COMP_CLAIMED = "CLAIMED"
COMP_SUCCEEDED = "SUCCEEDED"
COMP_FAILED = "FAILED"
COMP_UNKNOWN = "UNKNOWN"
COMP_MANUAL_RESTORED = "MANUALLY_RESTORED"
COMP_RESIDUAL_ACCEPTED = "RESIDUAL_ACCEPTED"
COMP_NOT_REQUIRED = "NOT_REQUIRED"
COMP_UNSUPPORTED = "UNSUPPORTED"

CLEAN_RESTORATION_STATES = {COMP_SUCCEEDED, COMP_MANUAL_RESTORED}
SETTLED_SUCCESS_STATES = CLEAN_RESTORATION_STATES | {COMP_RESIDUAL_ACCEPTED}

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]+\Z")


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def _row_to_dict(row: Optional[sqlite3.Row]) -> Optional[dict[str, Any]]:
    return dict(row) if row is not None else None


def parse_forward_outcome(req: ReportRequest) -> str:
    raw = (req.outcome or "").strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "success": SUCCEEDED,
        "succeeded": SUCCEEDED,
        "completed": SUCCEEDED,
        "complete": SUCCEEDED,
        "ok": SUCCEEDED,
        "done": SUCCEEDED,
        "not_executed": NOT_EXECUTED,
        "not_run": NOT_EXECUTED,
        "did_not_run": NOT_EXECUTED,
        "did_not_execute": NOT_EXECUTED,
        "unexecuted": NOT_EXECUTED,
        "never_ran": NOT_EXECUTED,
        "skipped": NOT_EXECUTED,
        "成功": SUCCEEDED,
        "已完成": SUCCEEDED,
        "完成": SUCCEEDED,
        "未执行": NOT_EXECUTED,
        "明确未执行": NOT_EXECUTED,
        "没有执行": NOT_EXECUTED,
        "未知": UNKNOWN,
        "结果未知": UNKNOWN,
        "unknown": UNKNOWN,
        "result_unknown": UNKNOWN,
        "timeout": UNKNOWN,
        "timed_out": UNKNOWN,
    }
    if raw:
        if raw in aliases:
            return aliases[raw]
        raise ApiError(
            400,
            "INVALID_OUTCOME",
            "Forward outcome must be SUCCEEDED, NOT_EXECUTED, or UNKNOWN.",
            {"received": req.outcome},
        )

    if req.unknown is True:
        return UNKNOWN
    if req.success is True:
        return SUCCEEDED
    if req.executed is False:
        return NOT_EXECUTED
    raise ApiError(
        400,
        "MISSING_OUTCOME",
        "Provide outcome/status as SUCCEEDED, NOT_EXECUTED, or UNKNOWN.",
    )


def parse_compensation_outcome(req: ReportRequest) -> str:
    raw = (req.outcome or "").strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "success": COMP_SUCCEEDED,
        "succeeded": COMP_SUCCEEDED,
        "compensated": COMP_SUCCEEDED,
        "compensation_succeeded": COMP_SUCCEEDED,
        "补偿成功": COMP_SUCCEEDED,
        "已补偿": COMP_SUCCEEDED,
        "ok": COMP_SUCCEEDED,
        "failed": COMP_FAILED,
        "failure": COMP_FAILED,
        "error": COMP_FAILED,
        "compensation_failed": COMP_FAILED,
        "补偿失败": COMP_FAILED,
        "失败": COMP_FAILED,
        "unknown": COMP_UNKNOWN,
        "result_unknown": COMP_UNKNOWN,
        "未知": COMP_UNKNOWN,
        "补偿结果未知": COMP_UNKNOWN,
        "timeout": COMP_UNKNOWN,
        "timed_out": COMP_UNKNOWN,
    }
    if raw in aliases:
        return aliases[raw]
    if req.unknown is True:
        return COMP_UNKNOWN
    if req.success is True:
        return COMP_SUCCEEDED
    if req.success is False:
        return COMP_FAILED
    raise ApiError(
        400,
        "INVALID_COMPENSATION_OUTCOME",
        "Compensation outcome must be SUCCEEDED, FAILED, or UNKNOWN.",
        {"received": req.outcome},
    )


class ReleaseService:
    def __init__(self, db_path: Optional[str] = ":memory:") -> None:
        self.db_path = resolve_database_path(db_path)
        self._memory_dsn: Optional[str] = None
        self._memory_keeper: Optional[sqlite3.Connection] = None
        if db_path == ":memory:":
            # A private shared-cache DSN lets short-lived connections in this
            # service see the same in-memory database. The keeper must stay open.
            self._memory_dsn = f"file:rs_{uuid.uuid4().hex}?mode=memory&cache=shared"
            keeper = sqlite3.connect(
                self._memory_dsn, uri=True, timeout=30.0, check_same_thread=False
            )
            keeper.row_factory = sqlite3.Row
            keeper.execute("PRAGMA foreign_keys = ON")
            keeper.execute("PRAGMA busy_timeout = 30000")
            init_db(keeper)
            self._memory_keeper = keeper
        else:
            # Ensure schema exists immediately, including for TestClient.
            conn = connect(db_path)
            try:
                init_db(conn)
            finally:
                conn.close()

    def _connect(self) -> sqlite3.Connection:
        if self.db_path == ":memory:":
            assert self._memory_dsn is not None
            conn = sqlite3.connect(
                self._memory_dsn, uri=True, timeout=30.0, check_same_thread=False
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA busy_timeout = 30000")
            conn.isolation_level = None
            return conn
        conn = connect(self.db_path)
        conn.isolation_level = None
        return conn

    @contextmanager
    def transaction(self) -> Iterable[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Batch creation and lookup
    # ------------------------------------------------------------------

    def create_batch(self, spec: BatchCreate) -> dict[str, Any]:
        batch_id = (spec.id or new_id("batch")).strip()
        if "/" in batch_id or len(batch_id) > 128:
            raise ApiError(422, "INVALID_BATCH_ID", "Batch id must be a short path-safe value.")

        names: set[str] = set()
        resources: set[str] = set()
        for op in spec.operations:
            if "/" in op.name:
                raise ApiError(422, "INVALID_OPERATION_NAME", "Operation name cannot contain '/'.")
            if op.name in names:
                raise ApiError(
                    422,
                    "DUPLICATE_OPERATION_NAME",
                    f"Operation name {op.name!r} is duplicated in batch.",
                )
            names.add(op.name)
            if op.resource_name in resources:
                raise ApiError(
                    422,
                    "DUPLICATE_RESOURCE_IN_BATCH",
                    f"Resource {op.resource_name!r} appears more than once in batch.",
                )
            resources.add(op.resource_name)

        by_name = {op.name: op for op in spec.operations}
        deps: dict[str, list[str]] = {}
        indegree = {name: 0 for name in names}
        for op in spec.operations:
            seen: set[str] = set()
            clean_deps: list[str] = []
            for dep in op.depends_on:
                dep = dep.strip()
                if not dep:
                    continue
                if dep == op.name:
                    raise ApiError(
                        422,
                        "SELF_DEPENDENCY",
                        f"Operation {op.name!r} cannot depend on itself.",
                    )
                if dep not in by_name:
                    raise ApiError(
                        422,
                        "UNKNOWN_PREREQUISITE",
                        f"Operation {op.name!r} depends on unknown operation {dep!r}.",
                    )
                if dep not in seen:
                    seen.add(dep)
                    clean_deps.append(dep)
            deps[op.name] = clean_deps
            indegree[op.name] = len(clean_deps)

        # Kahn topological validation/order.
        queue = [name for name, degree in indegree.items() if degree == 0]
        order: list[str] = []
        remaining = dict(indegree)
        while queue:
            name = queue.pop(0)
            order.append(name)
            for dependent in spec.operations:
                if name in deps[dependent.name]:
                    remaining[dependent.name] -= 1
                    if remaining[dependent.name] == 0:
                        queue.append(dependent.name)
        if len(order) != len(names):
            cyclic = sorted(name for name, degree in remaining.items() if degree > 0)
            raise ApiError(
                422,
                "DEPENDENCY_CYCLE",
                "Prerequisite graph must be acyclic.",
                {"operations": cyclic},
            )

        with self.transaction() as conn:
            existing = conn.execute(
                "SELECT id FROM batches WHERE id = ?", (batch_id,)
            ).fetchone()
            if existing:
                raise ApiError(409, "BATCH_EXISTS", f"Batch {batch_id!r} already exists.")

            ts = now_iso()
            conn.execute(
                """
                INSERT INTO batches
                  (id, name, status, auto_complete, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (batch_id, spec.name, ACTIVE, 1 if spec.auto_complete else 0, ts, ts),
            )

            op_ids: dict[str, str] = {}
            for position, op in enumerate(spec.operations):
                name = op.name
                op_id = new_id("op")
                op_ids[name] = op_id
                conn.execute(
                    """
                    INSERT INTO operations
                      (id, batch_id, name, resource_name, position, compensatable,
                       forward_status, compensation_status, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        op_id,
                        batch_id,
                        name,
                        op.resource_name,
                        position,
                        1 if op.compensatable else 0,
                        PENDING,
                        COMP_NOT_STARTED,
                        ts,
                        ts,
                    ),
                )

            for name, prerequisite_names in deps.items():
                op_id = op_ids[name]
                for prereq_name in prerequisite_names:
                    conn.execute(
                        """
                        INSERT INTO operation_dependencies
                          (batch_id, operation_id, prerequisite_id)
                        VALUES (?, ?, ?)
                        """,
                        (batch_id, op_id, op_ids[prereq_name]),
                    )

            self._event(conn, batch_id, None, "batch_created", {"operations": order})
            return self._batch_detail(conn, batch_id)

    def list_batches(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT id FROM batches ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (max(1, min(limit, 500)),),
            ).fetchall()
            return [self._batch_detail(conn, row["id"]) for row in rows]
        finally:
            conn.close()

    def get_batch(self, batch_ref: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            batch = self._get_batch_row(conn, batch_ref)
            return self._batch_detail(conn, batch["id"])
        finally:
            conn.close()

    def get_operation(self, operation_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            op = conn.execute(
                "SELECT * FROM operations WHERE id = ?", (operation_id,)
            ).fetchone()
            if op is None:
                # Also allow batch-name/name style "batch_id/operation_name".
                if "/" in operation_id:
                    batch_ref, name = operation_id.split("/", 1)
                    batch = self._get_batch_row(conn, batch_ref)
                    op = self._get_operation_row(conn, batch["id"], name)
                else:
                    raise ApiError(404, "OPERATION_NOT_FOUND", "Operation not found.")
            batch = self._get_batch_row(conn, op["batch_id"])
            detail = self._batch_detail(conn, batch["id"])
            return next(o for o in detail["operations"] if o["id"] == op["id"])
        finally:
            conn.close()

    def _get_batch_row(self, conn: sqlite3.Connection, batch_ref: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM batches WHERE id = ?", (batch_ref,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "BATCH_NOT_FOUND", f"Batch {batch_ref!r} not found.")
        return row

    def _get_operation_row(
        self, conn: sqlite3.Connection, batch_id: str, op_ref: str
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM operations WHERE batch_id = ? AND (id = ? OR name = ?)",
            (batch_id, op_ref, op_ref),
        ).fetchone()
        if row is None:
            raise ApiError(
                404,
                "OPERATION_NOT_FOUND",
                f"Operation {op_ref!r} not found in batch {batch_id!r}.",
            )
        return row

    def get_batch_operation(self, batch_ref: str, op_ref: str) -> dict[str, Any]:
        batch = self.get_batch(batch_ref)
        for op in batch["operations"]:
            if op["id"] == op_ref or op["name"] == op_ref:
                return op
        raise ApiError(404, "OPERATION_NOT_FOUND", f"Operation {op_ref!r} not found.")

    def resolve_flat_operation(self, operation_ref: str) -> tuple[str, str]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT batch_id, id FROM operations WHERE id = ?", (operation_ref,)
            ).fetchone()
            if row is None:
                raise ApiError(404, "OPERATION_NOT_FOUND", "Operation not found.")
            return row["batch_id"], row["id"]
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Forward execution claims and reports
    # ------------------------------------------------------------------

    def claim_forward(
        self, batch_ref: str, op_ref: str, req: Optional[ClaimRequest] = None
    ) -> dict[str, Any]:
        req = req or ClaimRequest()
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            op = self._get_operation_row(conn, batch["id"], op_ref)

            # Idempotent retry of a claim carrying the same client attempt id.
            if req.attempt_id:
                existing = conn.execute(
                    "SELECT * FROM operation_attempts WHERE id = ?", (req.attempt_id,)
                ).fetchone()
                if existing:
                    if existing["operation_id"] != op["id"]:
                        raise ApiError(
                            409,
                            "ATTEMPT_ID_IN_USE",
                            "Attempt id is already used by another operation.",
                        )
                    return self._claim_response(conn, batch["id"], existing["id"], idempotent=True)

            if batch["status"] != ACTIVE:
                raise ApiError(
                    409,
                    "FORWARD_CLAIMS_CLOSED",
                    "Batch is rollback/terminated/finished; no new forward operation can be claimed.",
                    {"batch_status": batch["status"]},
                )

            if op["forward_status"] != PENDING:
                raise ApiError(
                    409,
                    "OPERATION_NOT_CLAIMABLE",
                    "Operation has already been claimed or has a terminal/unknown result.",
                    {"forward_status": op["forward_status"]},
                )

            graph = self._graph(conn, batch["id"])
            blockers = [
                {"operation_id": prereq["id"], "name": prereq["name"], "status": prereq["forward_status"]}
                for prereq in graph["deps_objects"][op["id"]]
                if prereq["forward_status"] != SUCCEEDED
            ]
            if blockers:
                raise ApiError(
                    409,
                    "PREREQUISITES_NOT_SUCCEEDED",
                    "All prerequisite operations must be confirmed successful before claiming.",
                    {"prerequisites": blockers},
                )

            lock = conn.execute(
                "SELECT * FROM resource_locks WHERE resource_name = ? AND released_at IS NULL",
                (op["resource_name"],),
            ).fetchone()
            if lock is not None and lock["batch_id"] != batch["id"]:
                other = self._get_batch_row(conn, lock["batch_id"])
                raise ApiError(
                    409,
                    "RESOURCE_OCCUPIED",
                    "Resource is occupied by another unfinished release batch.",
                    {
                        "resource_name": op["resource_name"],
                        "other_batch_id": other["id"],
                        "locked_operation_id": lock["operation_id"],
                    },
                )

            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM operation_attempts WHERE operation_id = ?",
                (op["id"],),
            ).fetchone()["n"]
            attempt_id = req.attempt_id or new_id("att")
            if req.attempt_id and conn.execute(
                "SELECT 1 FROM operation_attempts WHERE id = ?", (attempt_id,)
            ).fetchone():
                raise ApiError(409, "ATTEMPT_ID_IN_USE", "Attempt id already exists.")

            ts = now_iso()
            try:
                conn.execute(
                    """
                    INSERT INTO operation_attempts
                      (id, batch_id, operation_id, attempt_no, executor_ref,
                       status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        attempt_id,
                        batch["id"],
                        op["id"],
                        attempt_no,
                        req.executor_ref,
                        "OPEN",
                        ts,
                    ),
                )
                conn.execute(
                    "INSERT INTO resource_locks (resource_name, batch_id, operation_id, status, acquired_at) "
                    "VALUES (?, ?, ?, 'HELD', ?)",
                    (op["resource_name"], batch["id"], op["id"], ts),
                )
            except sqlite3.IntegrityError as exc:
                raise ApiError(
                    409,
                    "RESOURCE_OCCUPIED",
                    "Resource is already occupied by another unfinished batch.",
                    {"resource_name": op["resource_name"]},
                ) from exc

            conn.execute(
                "UPDATE operations SET forward_status = ?, updated_at = ? WHERE id = ?",
                (CLAIMED, ts, op["id"]),
            )
            self._event(
                conn,
                batch["id"],
                op["id"],
                "forward_claimed",
                {"attempt_id": attempt_id, "executor_ref": req.executor_ref},
            )
            return self._claim_response(conn, batch["id"], attempt_id, status_code=201)

    def report_forward(self, attempt_id: str, req: ReportRequest) -> dict[str, Any]:
        outcome = parse_forward_outcome(req)
        with self.transaction() as conn:
            attempt = conn.execute(
                "SELECT * FROM operation_attempts WHERE id = ?", (attempt_id,)
            ).fetchone()
            if attempt is None:
                raise ApiError(404, "ATTEMPT_NOT_FOUND", "Operation attempt not found.")
            if req.attempt_id and str(req.attempt_id) != attempt_id:
                raise ApiError(400, "ATTEMPT_ID_MISMATCH", "Path and body attempt ids differ.")

            current = attempt["status"]
            if current in {SUCCEEDED, NOT_EXECUTED}:
                if current == outcome:
                    return self._report_response(conn, attempt["batch_id"], attempt_id, idempotent=True)
                raise ApiError(
                    409,
                    "ATTEMPT_ALREADY_FINAL",
                    "Attempt already has a different explicit final report.",
                    {"current": current, "received": outcome},
                )
            if current == UNKNOWN and outcome == UNKNOWN:
                return self._report_response(conn, attempt["batch_id"], attempt_id, idempotent=True)
            if current == UNKNOWN and outcome not in {SUCCEEDED, NOT_EXECUTED}:
                raise ApiError(
                    409,
                    "UNKNOWN_AWAITS_EXPLICIT_REPORT",
                    "An unknown result can only be clarified as succeeded or explicitly not executed; do not retry automatically.",
                )

            ts = now_iso()
            conn.execute(
                """
                UPDATE operation_attempts
                   SET status = ?, outcome = ?, message = ?, executor_ref = COALESCE(?, executor_ref),
                       reported_at = ?
                 WHERE id = ?
                """,
                (outcome, outcome, req.message, req.executor_ref, ts, attempt_id),
            )

            op = self._get_operation_row(conn, attempt["batch_id"], attempt["operation_id"])
            if outcome == SUCCEEDED:
                comp_status = (
                    COMP_PENDING if op["compensatable"] else COMP_UNSUPPORTED
                )
                conn.execute(
                    "UPDATE operations SET forward_status = ?, compensation_status = ?, updated_at = ? WHERE id = ?",
                    (SUCCEEDED, comp_status, ts, op["id"]),
                )
            elif outcome == NOT_EXECUTED:
                conn.execute(
                    """
                    UPDATE operations
                       SET forward_status = ?, compensation_status = ?, disposition_reason = ?, updated_at = ?
                     WHERE id = ?
                    """,
                    (NOT_EXECUTED, COMP_NOT_REQUIRED, "executor_reported_not_executed", ts, op["id"]),
                )
                self._begin_rollback(
                    conn,
                    attempt["batch_id"],
                    reason="operation_reported_not_executed",
                    requested_by=None,
                    ts=ts,
                )
            else:  # UNKNOWN: remains occupying and awaits clarification.
                conn.execute(
                    "UPDATE operations SET forward_status = ?, updated_at = ? WHERE id = ?",
                    (UNKNOWN, ts, op["id"]),
                )

            self._event(
                conn,
                attempt["batch_id"],
                op["id"],
                "forward_reported",
                {"attempt_id": attempt_id, "outcome": outcome, "message": req.message},
            )
            self._reconcile(conn, attempt["batch_id"], ts)
            return self._report_response(conn, attempt["batch_id"], attempt_id)

    def report_operation_forward(
        self, batch_ref: str, op_ref: str, req: ReportRequest
    ) -> dict[str, Any]:
        """Convenience endpoint allowing report by operation reference."""
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            op = self._get_operation_row(conn, batch["id"], op_ref)
            attempt_id = req.attempt_id
            if attempt_id:
                attempt = conn.execute(
                    "SELECT * FROM operation_attempts WHERE id = ? AND operation_id = ?",
                    (str(attempt_id), op["id"]),
                ).fetchone()
                if attempt is None:
                    raise ApiError(404, "ATTEMPT_NOT_FOUND_FOR_OPERATION", "Attempt does not belong to operation.")
                resolved_id = attempt["id"]
            else:
                attempt = conn.execute(
                    """
                    SELECT * FROM operation_attempts
                     WHERE operation_id = ? AND status IN ('OPEN', ?)
                     ORDER BY attempt_no DESC LIMIT 1
                    """,
                    (op["id"], UNKNOWN),
                ).fetchone()
                if attempt is None:
                    raise ApiError(
                        409,
                        "NO_REPORTABLE_ATTEMPT",
                        "Provide an attempt_id; no open or unknown attempt exists.",
                    )
                resolved_id = attempt["id"]
        return self.report_forward(resolved_id, req)

    # ------------------------------------------------------------------
    # Batch termination/completion
    # ------------------------------------------------------------------

    def terminate(self, batch_ref: str, req: Optional[TerminateRequest] = None) -> dict[str, Any]:
        req = req or TerminateRequest()
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            if batch["status"] in TERMINAL_BATCH_STATUSES:
                raise ApiError(
                    409,
                    "BATCH_ALREADY_ENDED",
                    "Finished batch cannot be terminated; its resources are already released.",
                    {"batch_status": batch["status"]},
                )
            ts = now_iso()
            self._begin_rollback(
                conn,
                batch["id"],
                reason=req.reason or "termination_requested",
                requested_by=req.requested_by,
                ts=ts,
            )
            if req.requested_by or req.reason:
                conn.execute(
                    "UPDATE batches SET requested_by = COALESCE(?, requested_by), terminate_reason = COALESCE(?, terminate_reason), updated_at = ? WHERE id = ?",
                    (req.requested_by, req.reason, ts, batch["id"]),
                )
            self._event(conn, batch["id"], None, "termination_requested", {"reason": req.reason})
            self._reconcile(conn, batch["id"], ts)
            return self._batch_detail(conn, batch["id"])

    def complete(self, batch_ref: str, requested_by: Optional[str] = None) -> dict[str, Any]:
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            if batch["status"] == COMPLETED:
                return self._batch_detail(conn, batch["id"])
            if batch["status"] != ACTIVE:
                raise ApiError(
                    409,
                    "BATCH_CANNOT_COMPLETE",
                    "Only an active all-successful batch can be completed; rollback is already required.",
                    {"batch_status": batch["status"]},
                )
            not_success = conn.execute(
                "SELECT name, forward_status FROM operations WHERE batch_id = ? AND forward_status != ?",
                (batch["id"], SUCCEEDED),
            ).fetchall()
            if not_success:
                raise ApiError(
                    409,
                    "NOT_ALL_OPERATIONS_SUCCEEDED",
                    "Batch can complete only after every operation is confirmed successful.",
                    {"operations": [_row_to_dict(r) for r in not_success]},
                )
            ts = now_iso()
            self._complete_batch(conn, batch["id"], ts)
            self._event(conn, batch["id"], None, "batch_completed", {"by": requested_by})
            return self._batch_detail(conn, batch["id"])

    def _begin_rollback(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        reason: str,
        requested_by: Optional[str],
        ts: str,
    ) -> None:
        batch = self._get_batch_row(conn, batch_id)
        if batch["status"] == ACTIVE:
            conn.execute(
                "UPDATE batches SET status = ?, terminate_reason = ?, requested_by = COALESCE(?, requested_by), updated_at = ? WHERE id = ?",
                (ROLLING_BACK, reason, requested_by, ts, batch_id),
            )
            # Never claimed is legally treated as explicitly not executed.
            conn.execute(
                """
                UPDATE operations
                   SET forward_status = ?, compensation_status = ?,
                       disposition_reason = 'never_claimed', updated_at = ?
                 WHERE batch_id = ? AND forward_status = ?
                """,
                (NOT_EXECUTED, COMP_NOT_REQUIRED, ts, batch_id, PENDING),
            )
            self._event(conn, batch_id, None, "rollback_started", {"reason": reason})

    def _complete_batch(self, conn: sqlite3.Connection, batch_id: str, ts: str) -> None:
        conn.execute(
            "UPDATE batches SET status = ?, closure_kind = NULL, completed_at = ?, released_at = ?, updated_at = ? WHERE id = ?",
            (COMPLETED, ts, ts, ts, batch_id),
        )
        self._release_locks(conn, batch_id, ts)

    def _close_rollback(
        self, conn: sqlite3.Connection, batch_id: str, has_residual: bool, ts: str
    ) -> None:
        status = CLOSED_RESIDUAL if has_residual else CLOSED_CLEAN
        kind = "RESIDUAL" if has_residual else "CLEAN"
        conn.execute(
            "UPDATE batches SET status = ?, closure_kind = ?, released_at = ?, updated_at = ? WHERE id = ?",
            (status, kind, ts, ts, batch_id),
        )
        self._release_locks(conn, batch_id, ts)
        self._event(
            conn,
            batch_id,
            None,
            "batch_closed",
            {"closure_kind": kind, "status": status},
        )

    def _release_locks(self, conn: sqlite3.Connection, batch_id: str, ts: str) -> None:
        conn.execute(
            "UPDATE resource_locks SET released_at = ? WHERE batch_id = ? AND released_at IS NULL",
            (ts, batch_id),
        )

    def _reconcile(self, conn: sqlite3.Connection, batch_id: str, ts: str) -> None:
        batch = self._get_batch_row(conn, batch_id)
        ops = conn.execute(
            "SELECT * FROM operations WHERE batch_id = ? ORDER BY position", (batch_id,)
        ).fetchall()

        if batch["status"] == ACTIVE and batch["auto_complete"]:
            if ops and all(op["forward_status"] == SUCCEEDED for op in ops):
                self._complete_batch(conn, batch_id, ts)
                return

        if batch["status"] == ROLLING_BACK:
            if all(self._operation_settled(op) for op in ops):
                has_residual = any(
                    op["compensation_status"] == COMP_RESIDUAL_ACCEPTED for op in ops
                )
                self._close_rollback(conn, batch_id, has_residual, ts)

    @staticmethod
    def _operation_settled(op: sqlite3.Row) -> bool:
        forward = op["forward_status"]
        if forward in {PENDING, CLAIMED, UNKNOWN}:
            return False
        if forward == NOT_EXECUTED:
            return True
        if forward == SUCCEEDED:
            return op["compensation_status"] in SETTLED_SUCCESS_STATES
        return False

    # ------------------------------------------------------------------
    # Compensation claims/reports
    # ------------------------------------------------------------------

    def claim_compensation(
        self, batch_ref: str, op_ref: str, req: Optional[ClaimRequest] = None
    ) -> dict[str, Any]:
        req = req or ClaimRequest()
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            op = self._get_operation_row(conn, batch["id"], op_ref)
            if req.attempt_id:
                existing = conn.execute(
                    "SELECT * FROM compensation_attempts WHERE id = ?", (req.attempt_id,)
                ).fetchone()
                if existing:
                    if existing["operation_id"] != op["id"]:
                        raise ApiError(409, "ATTEMPT_ID_IN_USE", "Compensation attempt id used elsewhere.")
                    return self._comp_claim_response(conn, batch["id"], existing["id"], idempotent=True)

            if batch["status"] != ROLLING_BACK:
                raise ApiError(
                    409,
                    "COMPENSATION_NOT_OPEN",
                    "Compensation claims are accepted only after rollback/termination starts.",
                    {"batch_status": batch["status"]},
                )

            blockers = self._compensation_claim_blockers(conn, op)
            if blockers:
                # Distinguish unsupported for convenient client handling.
                code = "COMPENSATION_NOT_ELIGIBLE"
                if "compensation_not_supported" in blockers:
                    code = "COMPENSATION_NOT_SUPPORTED"
                elif "compensation_result_unknown_needs_report" in blockers:
                    code = "COMPENSATION_RESULT_UNKNOWN"
                raise ApiError(
                    409,
                    code,
                    "Operation cannot be automatically compensated yet.",
                    {"blockers": blockers},
                )

            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM compensation_attempts WHERE operation_id = ?",
                (op["id"],),
            ).fetchone()["n"]
            attempt_id = req.attempt_id or new_id("catt")
            ts = now_iso()
            conn.execute(
                """
                INSERT INTO compensation_attempts
                  (id, batch_id, operation_id, attempt_no, executor_ref, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'OPEN', ?)
                """,
                (attempt_id, batch["id"], op["id"], attempt_no, req.executor_ref, ts),
            )
            conn.execute(
                "UPDATE operations SET compensation_status = ?, updated_at = ? WHERE id = ?",
                (COMP_CLAIMED, ts, op["id"]),
            )
            self._event(
                conn,
                batch["id"],
                op["id"],
                "compensation_claimed",
                {"attempt_id": attempt_id},
            )
            return self._comp_claim_response(conn, batch["id"], attempt_id, status_code=201)

    def report_compensation(self, attempt_id: str, req: ReportRequest) -> dict[str, Any]:
        outcome = parse_compensation_outcome(req)
        with self.transaction() as conn:
            attempt = conn.execute(
                "SELECT * FROM compensation_attempts WHERE id = ?", (attempt_id,)
            ).fetchone()
            if attempt is None:
                raise ApiError(404, "COMPENSATION_ATTEMPT_NOT_FOUND", "Compensation attempt not found.")

            current = attempt["status"]
            if current in {COMP_SUCCEEDED, COMP_FAILED}:
                if current == outcome:
                    return self._comp_report_response(conn, attempt["batch_id"], attempt_id, True)
                raise ApiError(409, "ATTEMPT_ALREADY_FINAL", "Compensation attempt already has a different final report.")
            if current == COMP_UNKNOWN and outcome == COMP_UNKNOWN:
                return self._comp_report_response(conn, attempt["batch_id"], attempt_id, True)
            if current == COMP_UNKNOWN and outcome not in {COMP_SUCCEEDED, COMP_FAILED}:
                raise ApiError(409, "UNKNOWN_AWAITS_EXPLICIT_REPORT", "Unknown compensation must be clarified explicitly.")

            ts = now_iso()
            conn.execute(
                """
                UPDATE compensation_attempts
                   SET status = ?, outcome = ?, message = ?, reported_at = ?,
                       executor_ref = COALESCE(?, executor_ref)
                 WHERE id = ?
                """,
                (outcome, outcome, req.message, ts, req.executor_ref, attempt_id),
            )
            op = self._get_operation_row(conn, attempt["batch_id"], attempt["operation_id"])
            # A human acceptance is terminal and must not be silently overwritten.
            if op["compensation_status"] not in {COMP_RESIDUAL_ACCEPTED, COMP_MANUAL_RESTORED}:
                conn.execute(
                    "UPDATE operations SET compensation_status = ?, updated_at = ? WHERE id = ?",
                    (outcome, ts, op["id"]),
                )
            self._event(
                conn,
                attempt["batch_id"],
                op["id"],
                "compensation_reported",
                {"attempt_id": attempt_id, "outcome": outcome},
            )
            self._reconcile(conn, attempt["batch_id"], ts)
            return self._comp_report_response(conn, attempt["batch_id"], attempt_id)

    def report_operation_compensation(
        self, batch_ref: str, op_ref: str, req: ReportRequest
    ) -> dict[str, Any]:
        """Record a compensation result by operation reference.

        If no compensation claim was created first, this accepts a direct local
        simulator/human record, but still enforces DAG/support eligibility.
        """
        outcome = parse_compensation_outcome(req)
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            op = self._get_operation_row(conn, batch["id"], op_ref)
            if batch["status"] != ROLLING_BACK:
                raise ApiError(409, "ROLLBACK_NOT_OPEN", "Compensation results are accepted during rollback.")

            attempt: Optional[sqlite3.Row] = None
            if req.attempt_id:
                attempt_id = str(req.attempt_id)
                attempt = conn.execute(
                    "SELECT * FROM compensation_attempts WHERE id = ?", (attempt_id,)
                ).fetchone()
                if attempt is not None and attempt["operation_id"] != op["id"]:
                    raise ApiError(400, "ATTEMPT_OPERATION_MISMATCH", "Attempt belongs to another operation.")
            else:
                attempt = conn.execute(
                    """
                    SELECT * FROM compensation_attempts
                     WHERE operation_id = ? AND status IN ('OPEN', ?)
                     ORDER BY attempt_no DESC LIMIT 1
                    """,
                    (op["id"], COMP_UNKNOWN),
                ).fetchone()

            ts = now_iso()
            if attempt is not None:
                self._apply_compensation_report(conn, attempt, outcome, req, ts)
                resolved_attempt_id = attempt["id"]
            else:
                blockers = self._compensation_claim_blockers(conn, op)
                if blockers:
                    code = "COMPENSATION_NOT_ELIGIBLE"
                    if "compensation_not_supported" in blockers:
                        code = "COMPENSATION_NOT_SUPPORTED"
                    elif "compensation_claim_in_flight" in blockers:
                        code = "COMPENSATION_CLAIM_IN_FLIGHT"
                    elif "compensation_result_unknown_needs_report" in blockers:
                        code = "COMPENSATION_RESULT_UNKNOWN"
                    raise ApiError(409, code, "Cannot record compensation result yet.", {"blockers": blockers})

                attempt_no = conn.execute(
                    "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM compensation_attempts WHERE operation_id = ?",
                    (op["id"],),
                ).fetchone()["n"]
                resolved_attempt_id = str(req.attempt_id) if req.attempt_id else new_id("catt")
                conn.execute(
                    """
                    INSERT INTO compensation_attempts
                      (id, batch_id, operation_id, attempt_no, executor_ref, status,
                       outcome, message, created_at, reported_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        resolved_attempt_id,
                        batch["id"],
                        op["id"],
                        attempt_no,
                        req.executor_ref or "direct-report",
                        outcome,
                        outcome,
                        req.message,
                        ts,
                        ts,
                    ),
                )
                if op["compensation_status"] not in {COMP_RESIDUAL_ACCEPTED, COMP_MANUAL_RESTORED}:
                    conn.execute(
                        "UPDATE operations SET compensation_status = ?, updated_at = ? WHERE id = ?",
                        (outcome, ts, op["id"]),
                    )
                self._event(
                    conn,
                    batch["id"],
                    op["id"],
                    "compensation_directly_reported",
                    {"attempt_id": resolved_attempt_id, "outcome": outcome},
                )

            self._reconcile(conn, batch["id"], ts)
            return self._comp_report_response(conn, batch["id"], resolved_attempt_id)

    def _apply_compensation_report(
        self,
        conn: sqlite3.Connection,
        attempt: sqlite3.Row,
        outcome: str,
        req: ReportRequest,
        ts: str,
    ) -> None:
        current = attempt["status"]
        if current in {COMP_SUCCEEDED, COMP_FAILED}:
            if current == outcome:
                return
            raise ApiError(409, "ATTEMPT_ALREADY_FINAL", "Compensation attempt already has a different final report.")
        if current == COMP_UNKNOWN and outcome == COMP_UNKNOWN:
            return
        if current == COMP_UNKNOWN and outcome not in {COMP_SUCCEEDED, COMP_FAILED}:
            raise ApiError(409, "UNKNOWN_AWAITS_EXPLICIT_REPORT", "Unknown compensation must be clarified explicitly.")

        conn.execute(
            """
            UPDATE compensation_attempts
               SET status = ?, outcome = ?, message = ?, reported_at = ?,
                   executor_ref = COALESCE(?, executor_ref)
             WHERE id = ?
            """,
            (outcome, outcome, req.message, ts, req.executor_ref, attempt["id"]),
        )
        op = self._get_operation_row(conn, attempt["batch_id"], attempt["operation_id"])
        if op["compensation_status"] not in {COMP_RESIDUAL_ACCEPTED, COMP_MANUAL_RESTORED}:
            conn.execute(
                "UPDATE operations SET compensation_status = ?, updated_at = ? WHERE id = ?",
                (outcome, ts, op["id"]),
            )
        self._event(
            conn,
            attempt["batch_id"],
            op["id"],
            "compensation_reported",
            {"attempt_id": attempt["id"], "outcome": outcome},
        )

    def _compensation_claim_blockers(
        self, conn: sqlite3.Connection, op: sqlite3.Row
    ) -> list[str]:
        blockers: list[str] = []
        if op["forward_status"] != SUCCEEDED:
            blockers.append("forward_result_not_confirmed_success")
        if not op["compensatable"]:
            blockers.append("compensation_not_supported")
        if op["compensation_status"] == COMP_RESIDUAL_ACCEPTED:
            blockers.append("residual_already_accepted")
        if op["compensation_status"] in CLEAN_RESTORATION_STATES:
            blockers.append("already_restored")
        if op["compensation_status"] == COMP_CLAIMED:
            blockers.append("compensation_claim_in_flight")
        if op["compensation_status"] == COMP_UNKNOWN:
            blockers.append("compensation_result_unknown_needs_report")

        graph = self._graph(conn, op["batch_id"])
        for dep_id in graph["descendants"][op["id"]]:
            dep = graph["by_id"][dep_id]
            if dep["forward_status"] == NOT_EXECUTED:
                continue
            if dep["compensation_status"] in CLEAN_RESTORATION_STATES:
                continue
            blockers.append(
                f"dependent_{dep['name']}_{dep['forward_status']}_{dep['compensation_status']}"
            )
        return blockers

    # ------------------------------------------------------------------
    # Human restoration / residual acceptance
    # ------------------------------------------------------------------

    def manual_restore(
        self, batch_ref: str, op_ref: str, req: Optional[ManualActionRequest] = None
    ) -> dict[str, Any]:
        req = req or ManualActionRequest()
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            op = self._get_operation_row(conn, batch["id"], op_ref)
            if batch["status"] != ROLLING_BACK:
                raise ApiError(409, "ROLLBACK_NOT_OPEN", "Manual restoration is recorded during rollback.")
            if op["compensation_status"] == COMP_MANUAL_RESTORED:
                return self._batch_detail(conn, batch["id"])
            if op["compensation_status"] == COMP_RESIDUAL_ACCEPTED:
                raise ApiError(
                    409,
                    "RESIDUAL_ALREADY_ACCEPTED",
                    "Residual was accepted; retain that decision or create a new audited remediation batch.",
                )
            self._manual_gate(conn, op)
            ts = now_iso()
            conn.execute(
                """
                UPDATE operations
                   SET compensation_status = ?, restored_by = ?, restore_note = ?,
                       restored_at = ?, updated_at = ?
                 WHERE id = ?
                """,
                (COMP_MANUAL_RESTORED, req.accepted_by or "human", req.note, ts, ts, op["id"]),
            )
            self._event(
                conn,
                batch["id"],
                op["id"],
                "manual_restore_reported",
                {"by": req.accepted_by, "note": req.note},
            )
            self._reconcile(conn, batch["id"], ts)
            return self._batch_detail(conn, batch["id"])

    def accept_residual(
        self, batch_ref: str, op_ref: str, req: Optional[AcceptResidualRequest] = None
    ) -> dict[str, Any]:
        req = req or AcceptResidualRequest()
        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            root = self._get_operation_row(conn, batch["id"], op_ref)
            root_already_accepted = root["compensation_status"] == COMP_RESIDUAL_ACCEPTED
            if batch["status"] != ROLLING_BACK:
                raise ApiError(409, "ROLLBACK_NOT_OPEN", "Residual can be accepted only while rollback is open.")
            if root_already_accepted and not req.include_prerequisites:
                return self._batch_detail(conn, batch["id"])
            if not root_already_accepted and root["compensation_status"] in CLEAN_RESTORATION_STATES:
                raise ApiError(409, "ALREADY_RESTORED", "Operation is already cleanly restored.")
            # Further residual propagation may pass a descendant that was
            # already explicitly accepted as residual. A clean manual restore
            # uses the strict mode and still rejects that case.
            self._manual_gate(conn, root, allow_residual_descendants=True)

            graph = self._graph(conn, batch["id"])
            included: list[str] = []
            if req.include_prerequisites:
                for anc_id in graph["ancestors"][root["id"]]:
                    anc = graph["by_id"][anc_id]
                    if anc["forward_status"] != SUCCEEDED:
                        continue
                    if anc["compensation_status"] in SETTLED_SUCCESS_STATES:
                        continue
                    if anc["compensation_status"] == COMP_CLAIMED:
                        raise ApiError(
                            409,
                            "PREREQUISITE_COMPENSATION_IN_FLIGHT",
                            f"Prerequisite {anc['name']} has a compensation claim in flight.",
                        )
                    included.append(anc["id"])

            ts = now_iso()
            acceptance_id = new_id("res")
            operation_ids = [root["id"], *included]
            conn.execute(
                """
                INSERT INTO residual_acceptances
                  (id, batch_id, root_operation_id, accepted_by, note,
                   included_operation_ids, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    acceptance_id,
                    batch["id"],
                    root["id"],
                    req.accepted_by or "human",
                    req.note,
                    json.dumps(operation_ids),
                    ts,
                ),
            )
            for op_id in operation_ids:
                conn.execute(
                    "UPDATE operations SET compensation_status = ?, residual_acceptance_id = ?, updated_at = ? WHERE id = ?",
                    (COMP_RESIDUAL_ACCEPTED, acceptance_id, ts, op_id),
                )
            self._event(
                conn,
                batch["id"],
                root["id"],
                "residual_accepted",
                {"acceptance_id": acceptance_id, "operations": operation_ids},
            )
            self._reconcile(conn, batch["id"], ts)
            detail = self._batch_detail(conn, batch["id"])
            detail["last_acceptance_id"] = acceptance_id
            return detail

    def _manual_gate(
        self,
        conn: sqlite3.Connection,
        root: sqlite3.Row,
        allow_residual_descendants: bool = False,
    ) -> None:
        if root["forward_status"] != SUCCEEDED:
            raise ApiError(
                409,
                "FORWARD_RESULT_NOT_SUCCESS",
                "Human restoration/residual handling requires an explicitly successful forward result.",
                {"forward_status": root["forward_status"]},
            )

        graph = self._graph(conn, root["batch_id"])
        affected = [root["id"], *graph["descendants"][root["id"]]]
        for op_id in affected:
            op = graph["by_id"][op_id]
            if op["forward_status"] == CLAIMED:
                raise ApiError(
                    409,
                    "IN_FLIGHT_FORWARD_CLAIM",
                    "The operation or a dependent still has a claimed operation without final report.",
                    {"operation": op["name"]},
                )
            if op["forward_status"] == UNKNOWN:
                raise ApiError(
                    409,
                    "UNKNOWN_FORWARD_RESULT",
                    "An operation or dependent has unknown forward result and must receive an explicit report first.",
                    {"operation": op["name"]},
                )
            if op["compensation_status"] == COMP_CLAIMED:
                raise ApiError(
                    409,
                    "IN_FLIGHT_COMPENSATION_CLAIM",
                    "The operation or a dependent has a compensation claim in flight.",
                    {"operation": op["name"]},
                )

        for dep_id in graph["descendants"][root["id"]]:
            dep = graph["by_id"][dep_id]
            if dep["forward_status"] == NOT_EXECUTED:
                continue
            if dep["compensation_status"] in CLEAN_RESTORATION_STATES:
                continue
            if (
                allow_residual_descendants
                and dep["compensation_status"] == COMP_RESIDUAL_ACCEPTED
            ):
                continue
            raise ApiError(
                409,
                "DEPENDENTS_NOT_RESOLVED",
                "All direct/indirect dependents must be not executed or cleanly restored first.",
                {
                    "operation": dep["name"],
                    "forward_status": dep["forward_status"],
                    "compensation_status": dep["compensation_status"],
                },
            )

    # ------------------------------------------------------------------
    # Resources and attempts
    # ------------------------------------------------------------------

    def list_resources(self, include_released: bool = False) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            where = "" if include_released else "WHERE l.released_at IS NULL"
            rows = conn.execute(
                f"""
                SELECT l.*, b.status AS batch_status, o.name AS operation_name,
                       o.compensation_status, o.residual_acceptance_id
                  FROM resource_locks l
                  JOIN batches b ON b.id = l.batch_id
                  JOIN operations o ON o.id = l.operation_id
                  {where}
                 ORDER BY l.resource_name, l.acquired_at
                """
            ).fetchall()
            result = []
            for row in rows:
                item = _row_to_dict(row)
                item["occupied"] = row["released_at"] is None
                result.append(item)
            return result
        finally:
            conn.close()

    def get_attempt(self, attempt_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM operation_attempts WHERE id = ?", (attempt_id,)).fetchone()
            if row is None:
                raise ApiError(404, "ATTEMPT_NOT_FOUND", "Attempt not found.")
            return _row_to_dict(row) or {}
        finally:
            conn.close()

    def get_compensation_attempt(self, attempt_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM compensation_attempts WHERE id = ?", (attempt_id,)).fetchone()
            if row is None:
                raise ApiError(404, "ATTEMPT_NOT_FOUND", "Compensation attempt not found.")
            return _row_to_dict(row) or {}
        finally:
            conn.close()

    def list_events(self, batch_ref: str, limit: int = 200) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            batch = self._get_batch_row(conn, batch_ref)
            rows = conn.execute(
                "SELECT * FROM events WHERE batch_id = ? ORDER BY id ASC LIMIT ?",
                (batch["id"], max(1, min(limit, 1000))),
            ).fetchall()
            events = []
            for row in rows:
                item = _row_to_dict(row) or {}
                try:
                    item["payload"] = json.loads(item.get("payload") or "{}")
                except json.JSONDecodeError:
                    pass
                events.append(item)
            return events
        finally:
            conn.close()

    def get_resource(self, resource_name: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT l.*, b.id AS batch_id, b.status AS batch_status,
                       o.name AS operation_name, o.compensation_status,
                       o.residual_acceptance_id
                  FROM resource_locks l
                  JOIN batches b ON b.id = l.batch_id
                  JOIN operations o ON o.id = l.operation_id
                 WHERE l.resource_name = ? AND l.released_at IS NULL
                """,
                (resource_name,),
            ).fetchone()
            if row is None:
                known = conn.execute(
                    "SELECT batch_id, name FROM operations WHERE resource_name = ? LIMIT 1",
                    (resource_name,),
                ).fetchone()
                return {
                    "resource_name": resource_name,
                    "occupied": False,
                    "known_to_service": known is not None,
                    "last_operation": _row_to_dict(known),
                }
            item = _row_to_dict(row) or {}
            item["occupied"] = True
            return item
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Serialization / graph
    # ------------------------------------------------------------------

    def _graph(self, conn: sqlite3.Connection, batch_id: str) -> dict[str, Any]:
        ops = conn.execute(
            "SELECT * FROM operations WHERE batch_id = ? ORDER BY position", (batch_id,)
        ).fetchall()
        by_id = {op["id"]: op for op in ops}
        deps: dict[str, set[str]] = {op["id"]: set() for op in ops}
        dependents: dict[str, set[str]] = {op["id"]: set() for op in ops}
        rows = conn.execute(
            "SELECT operation_id, prerequisite_id FROM operation_dependencies WHERE batch_id = ?",
            (batch_id,),
        ).fetchall()
        for row in rows:
            deps[row["operation_id"]].add(row["prerequisite_id"])
            dependents[row["prerequisite_id"]].add(row["operation_id"])

        def closure(start: str, edges: dict[str, set[str]]) -> set[str]:
            seen: set[str] = set()
            stack = list(edges.get(start, set()))
            while stack:
                current = stack.pop()
                if current in seen:
                    continue
                seen.add(current)
                stack.extend(edges.get(current, set()) - seen)
            return seen

        ancestors = {op_id: closure(op_id, deps) for op_id in by_id}
        descendants = {op_id: closure(op_id, dependents) for op_id in by_id}
        deps_objects = {
            op_id: [by_id[x] for x in sorted(ids, key=lambda x: by_id[x]["position"])]
            for op_id, ids in deps.items()
        }
        return {
            "by_id": by_id,
            "deps": deps,
            "dependents": dependents,
            "ancestors": ancestors,
            "descendants": descendants,
            "deps_objects": deps_objects,
        }

    def _batch_detail(self, conn: sqlite3.Connection, batch_id: str) -> dict[str, Any]:
        batch = self._get_batch_row(conn, batch_id)
        graph = self._graph(conn, batch_id)
        ops: list[dict[str, Any]] = []

        for op_id, op in graph["by_id"].items():
            attempt = conn.execute(
                "SELECT * FROM operation_attempts WHERE operation_id = ? ORDER BY attempt_no DESC LIMIT 1",
                (op_id,),
            ).fetchone()
            comp_attempt = conn.execute(
                "SELECT * FROM compensation_attempts WHERE operation_id = ? ORDER BY attempt_no DESC LIMIT 1",
                (op_id,),
            ).fetchone()
            lock = conn.execute(
                "SELECT * FROM resource_locks WHERE operation_id = ? ORDER BY acquired_at DESC LIMIT 1",
                (op_id,),
            ).fetchone()

            prereq_names = [
                graph["by_id"][x]["name"]
                for x in sorted(graph["deps"][op_id], key=lambda x: graph["by_id"][x]["position"])
            ]
            dependent_names = [
                graph["by_id"][x]["name"]
                for x in sorted(graph["dependents"][op_id], key=lambda x: graph["by_id"][x]["position"])
            ]
            descendant_names = [
                graph["by_id"][x]["name"]
                for x in sorted(graph["descendants"][op_id], key=lambda x: graph["by_id"][x]["position"])
            ]

            can_claim = (
                batch["status"] == ACTIVE
                and op["forward_status"] == PENDING
                and all(
                    graph["by_id"][p]["forward_status"] == SUCCEEDED
                    for p in graph["deps"][op_id]
                )
            )
            comp_blockers = self._compensation_claim_blockers(conn, op)
            # Some blockers describe current state rather than DAG; expose both.
            comp_eligible = not comp_blockers and batch["status"] == ROLLING_BACK

            if batch["status"] == COMPLETED:
                rollback_outcome = "NOT_REQUIRED_SUCCESSFUL_BATCH"
            elif op["forward_status"] == PENDING:
                rollback_outcome = "PENDING"
            elif op["forward_status"] in {CLAIMED, UNKNOWN}:
                rollback_outcome = "AWAITING_EXPLICIT_FORWARD_REPORT"
            elif op["forward_status"] == NOT_EXECUTED:
                rollback_outcome = "NOT_EXECUTED"
            elif op["compensation_status"] == COMP_SUCCEEDED:
                rollback_outcome = "COMPENSATED"
            elif op["compensation_status"] == COMP_MANUAL_RESTORED:
                rollback_outcome = "MANUALLY_RESTORED_CLEAN"
            elif op["compensation_status"] == COMP_RESIDUAL_ACCEPTED:
                rollback_outcome = "RESIDUAL_ACCEPTED"
            elif op["compensation_status"] == COMP_FAILED:
                rollback_outcome = "COMPENSATION_FAILED"
            elif op["compensation_status"] == COMP_UNKNOWN:
                rollback_outcome = "COMPENSATION_UNKNOWN"
            elif op["compensation_status"] == COMP_CLAIMED:
                rollback_outcome = "COMPENSATION_IN_FLIGHT"
            elif op["compensation_status"] == COMP_UNSUPPORTED:
                rollback_outcome = "NEEDS_MANUAL_RESTORE_OR_RESIDUAL_ACCEPTANCE"
            else:
                rollback_outcome = "PENDING_COMPENSATION"

            ops.append(
                {
                    "id": op["id"],
                    "name": op["name"],
                    "resource_name": op["resource_name"],
                    "depends_on": prereq_names,
                    "required_by": dependent_names,
                    "all_dependents": descendant_names,
                    "compensatable": bool(op["compensatable"]),
                    "forward_status": op["forward_status"],
                    "status": op["forward_status"],
                    "compensation_status": op["compensation_status"],
                    "rollback_outcome": rollback_outcome,
                    "settled": self._operation_settled(op),
                    "can_claim_forward": can_claim,
                    "claimable": can_claim,
                    "compensation_eligible": comp_eligible,
                    "compensation_blockers": comp_blockers,
                    "residual_accepted": op["compensation_status"] == COMP_RESIDUAL_ACCEPTED,
                    "manual_restored": op["compensation_status"] == COMP_MANUAL_RESTORED,
                    "disposition_reason": op["disposition_reason"],
                    "restored_by": op["restored_by"],
                    "restore_note": op["restore_note"],
                    "restored_at": op["restored_at"],
                    "residual_acceptance_id": op["residual_acceptance_id"],
                    "latest_attempt": _row_to_dict(attempt),
                    "latest_compensation_attempt": _row_to_dict(comp_attempt),
                    "resource_lock": _row_to_dict(lock),
                }
            )

        # Position order from DB, but dict construction followed position already.
        resources = self.list_resources_for_batch(conn, batch_id)
        any_residual = any(o["residual_accepted"] for o in ops)
        all_settled = all(o["settled"] for o in ops)
        all_forward_succeeded = all(o["forward_status"] == SUCCEEDED for o in ops)
        released = batch["released_at"] is not None

        return {
            "id": batch["id"],
            "name": batch["name"],
            "status": batch["status"],
            "state": batch["status"],
            "phase": batch["status"],
            "can_complete": batch["status"] == ACTIVE and all_forward_succeeded,
            "completable": batch["status"] == ACTIVE and all_forward_succeeded,
            "closure_kind": batch["closure_kind"],
            "rollback_kind": batch["closure_kind"],
            "released": released,
            "resources_released": released,
            "ended": batch["status"] in TERMINAL_BATCH_STATUSES,
            "finished": batch["status"] in TERMINAL_BATCH_STATUSES,
            "clean_rollback": batch["status"] == CLOSED_CLEAN,
            "residual_rollback": batch["status"] == CLOSED_RESIDUAL,
            "has_accepted_residual": any_residual,
            "has_residual": any_residual,
            "all_operations_settled": all_settled,
            "terminate_reason": batch["terminate_reason"],
            "requested_by": batch["requested_by"],
            "created_at": batch["created_at"],
            "updated_at": batch["updated_at"],
            "completed_at": batch["completed_at"],
            "released_at": batch["released_at"],
            "operations": ops,
            "resources": resources,
            "counts": {
                "operations": len(ops),
                "succeeded": sum(o["forward_status"] == SUCCEEDED for o in ops),
                "not_executed": sum(o["forward_status"] == NOT_EXECUTED for o in ops),
                "unknown": sum(o["forward_status"] == UNKNOWN for o in ops),
                "claimed": sum(o["forward_status"] == CLAIMED for o in ops),
                "pending": sum(o["forward_status"] == PENDING for o in ops),
                "compensated": sum(o["compensation_status"] == COMP_SUCCEEDED for o in ops),
                "manually_restored": sum(o["manual_restored"] for o in ops),
                "residual_accepted": sum(o["residual_accepted"] for o in ops),
            },
        }

    def list_resources_for_batch(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> list[dict[str, Any]]:
        rows = conn.execute(
            """
            SELECT l.resource_name, l.status, l.acquired_at, l.released_at,
                   o.name AS operation_name, l.operation_id
              FROM resource_locks l
              JOIN operations o ON o.id = l.operation_id
             WHERE l.batch_id = ?
             ORDER BY l.resource_name
            """,
            (batch_id,),
        ).fetchall()
        result = []
        for row in rows:
            item = _row_to_dict(row)
            item["occupied"] = row["released_at"] is None
            result.append(item)
        return result

    # ------------------------------------------------------------------
    # Small response helpers/events
    # ------------------------------------------------------------------

    def _event(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        operation_id: Optional[str],
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        conn.execute(
            "INSERT INTO events (batch_id, operation_id, event_type, payload, created_at) VALUES (?, ?, ?, ?, ?)",
            (batch_id, operation_id, event_type, json.dumps(payload, ensure_ascii=False), now_iso()),
        )

    def _claim_response(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        attempt_id: str,
        idempotent: bool = False,
        status_code: int = 201,
    ) -> dict[str, Any]:
        attempt = conn.execute(
            "SELECT * FROM operation_attempts WHERE id = ?", (attempt_id,)
        ).fetchone()
        op = self._get_operation_row(conn, batch_id, attempt["operation_id"])
        return {
            "status_code": 200 if idempotent else status_code,
            "id": attempt_id,
            "attempt_id": attempt_id,
            "attempt_number": attempt["attempt_no"],
            "attempt_no": attempt["attempt_no"],
            "batch_id": batch_id,
            "operation_id": op["id"],
            "operation": op["name"],
            "operation_name": op["name"],
            "resource_name": op["resource_name"],
            "attempt": _row_to_dict(attempt),
            "idempotent_replay": idempotent,
            "batch": self._batch_detail(conn, batch_id),
        }

    def _comp_claim_response(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        attempt_id: str,
        idempotent: bool = False,
        status_code: int = 201,
    ) -> dict[str, Any]:
        attempt = conn.execute(
            "SELECT * FROM compensation_attempts WHERE id = ?", (attempt_id,)
        ).fetchone()
        op = self._get_operation_row(conn, batch_id, attempt["operation_id"])
        return {
            "status_code": 200 if idempotent else status_code,
            "id": attempt_id,
            "compensation_attempt_id": attempt_id,
            "attempt_id": attempt_id,
            "attempt_number": attempt["attempt_no"],
            "attempt_no": attempt["attempt_no"],
            "batch_id": batch_id,
            "operation_id": op["id"],
            "operation_name": op["name"],
            "attempt": _row_to_dict(attempt),
            "idempotent_replay": idempotent,
            "batch": self._batch_detail(conn, batch_id),
        }

    def _report_response(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        attempt_id: str,
        idempotent: bool = False,
    ) -> dict[str, Any]:
        attempt = conn.execute(
            "SELECT * FROM operation_attempts WHERE id = ?", (attempt_id,)
        ).fetchone()
        return {
            "attempt_id": attempt_id,
            "idempotent_replay": idempotent,
            "attempt": _row_to_dict(attempt),
            "batch": self._batch_detail(conn, batch_id),
        }

    def _comp_report_response(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        attempt_id: str,
        idempotent: bool = False,
    ) -> dict[str, Any]:
        attempt = conn.execute(
            "SELECT * FROM compensation_attempts WHERE id = ?", (attempt_id,)
        ).fetchone()
        return {
            "compensation_attempt_id": attempt_id,
            "attempt_id": attempt_id,
            "idempotent_replay": idempotent,
            "attempt": _row_to_dict(attempt),
            "batch": self._batch_detail(conn, batch_id),
        }
