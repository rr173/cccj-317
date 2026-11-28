"""Core state transitions and SQLite persistence for release batches."""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Optional

from .db import connect, init_db, resolve_database_path
from .models import (
    AcceptResidualRequest,
    ArtifactActionRequest,
    ArtifactRegister,
    BatchCreate,
    ClaimRequest,
    DutyWindowSpec,
    ManualActionRequest,
    OncallGroupConfig,
    ReportRequest,
    ReservationCreate,
    ReservationUpdate,
    TerminateRequest,
)
from .scheduling import (
    TimeParseError,
    duration_minutes,
    duration_seconds,
    find_earliest_slot,
    minute_iso,
    now_minute,
    utc_minute,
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

# Artifact protection reasons (why a retired version cannot be reclaimed).
PROTECT_EFFECTIVE = "effective_version"            # still the resource's live version
PROTECT_CLAIM_IN_FLIGHT = "claim_in_flight"        # target or original of an undecided claim
PROTECT_ORIGINAL_RETAINED = "original_retained"    # rollback source kept after a decided result
PROTECT_ROLLBACK_SOURCE = "rollback_source"        # original kept while a rollback is still possible
PROTECT_INDIRECT = "indirect_dependency"           # root cause is an indirect dependency

# Reservation states
RES_ACTIVE = "ACTIVE"          # booked, not yet claimed
RES_CONSUMED = "CONSUMED"      # booked and a run slot was taken; still a valid booking
RES_SUPERSEDED = "SUPERSEDED"  # replaced by a rebooking
RES_CANCELLED = "CANCELLED"    # operator cancelled before any claim
RES_EXPIRED = "EXPIRED"        # window passed without a successful claim
RES_ENDED = "ENDED"            # batch ended before the booked window passed
# Only ACTIVE/CONSUMED entries occupy the calendar; the others describe how a
# booking ended and remain available as history.
RESERVATION_BLOCKING_STATES = (RES_ACTIVE, RES_CONSUMED)

# Reservation display states (what an operator sees, independent of where the
# batch is in its lifecycle):
#   BOOKED_NOT_STARTED   booked, before the window starts
#   BOOKED_IN_WINDOW     booked, inside the window but no claim yet
#   RESERVATION_EXPIRED  window passed without any successful claim
#   RUNNING              running inside its booked window
#   RUNNING_OVERDUE      running after the booked window ended
#   ENDED / CANCELLED / SUPERSEDED
RS_BOOKED_NOT_STARTED = "BOOKED_NOT_STARTED"
RS_BOOKED_IN_WINDOW = "BOOKED_IN_WINDOW"
RS_RESERVATION_EXPIRED = "RESERVATION_EXPIRED"
RS_RUNNING = "RUNNING"
RS_RUNNING_OVERDUE = "RUNNING_OVERDUE"
RS_ENDED = "ENDED"
RS_CANCELLED = "CANCELLED"
RS_SUPERSEDED = "SUPERSEDED"

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]+\Z")

# Staged rollout plan states.
PLAN_ACTIVE = "ACTIVE"                    # at least one stage still runs/waits
PLAN_ROLLING_BACK = "ROLLING_BACK"        # whole-plan rollback in progress
PLAN_SUCCEEDED = "SUCCEEDED"              # last stage passed its health check
PLAN_CLOSED_CLEAN = "CLOSED_CLEAN"        # rollback finished without residual
PLAN_CLOSED_RESIDUAL = "CLOSED_RESIDUAL"  # rollback finished with accepted residual
PLAN_TERMINAL_STATUSES = {
    PLAN_SUCCEEDED,
    PLAN_CLOSED_CLEAN,
    PLAN_CLOSED_RESIDUAL,
}

# Rollout stage states.
STAGE_PENDING = "PENDING"                  # not reached yet
STAGE_ACTIVE = "ACTIVE"                    # its batch may take new forward claims
STAGE_AWAITING_HEALTH = "AWAITING_HEALTH"  # all ops succeeded, waiting for verdict
STAGE_PASSED = "PASSED"                    # health PASS recorded
STAGE_FAILED = "FAILED"                    # health FAIL recorded; triggers rollback
STAGE_ROLLING_BACK = "ROLLING_BACK"        # being disposed during plan rollback
STAGE_SKIPPED = "SKIPPED"                  # never started, rolled back without action
STAGE_DISPOSED_CLEAN = "DISPOSED_CLEAN"    # member batch closed clean
STAGE_DISPOSED_RESIDUAL = "DISPOSED_RESIDUAL"

# The resource_locks.status value used while a plan reserves a resource before
# its member batch has claimed the operation.
LOCK_PLAN_RESERVED = "PLAN_RESERVED"

WEEKDAY_NAMES = {
    "monday": 0,
    "mon": 0,
    "tuesday": 1,
    "tue": 1,
    "tues": 1,
    "wednesday": 2,
    "wed": 2,
    "thursday": 3,
    "thu": 3,
    "thur": 3,
    "thurs": 3,
    "friday": 4,
    "fri": 4,
    "saturday": 5,
    "sat": 5,
    "sunday": 6,
    "sun": 6,
}

WEEKDAY_CANONICAL = [
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
]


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
    def __init__(
        self,
        db_path: Optional[str] = ":memory:",
        clock: Optional[Callable[[], datetime]] = None,
        timezone_name: str = "UTC",
    ) -> None:
        self.db_path = resolve_database_path(db_path)
        self._clock = clock
        self.timezone_name = timezone_name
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

    def _now(self) -> datetime:
        if self._clock is not None:
            value = self._clock()
        else:
            value = datetime.now(timezone.utc)
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def _now_iso(self) -> str:
        return self._now().isoformat()

    def _now_minute(self) -> int:
        return now_minute(self._now())

    def current_time(self) -> dict[str, Any]:
        current = self._now()
        return {
            "now": current.isoformat(),
            "now_iso": current.isoformat(),
            "now_minute": now_minute(current),
            "now_minute_iso": minute_iso(now_minute(current)),
            "timezone": self.timezone_name,
        }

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

            # Pinning a version is validated at creation time: the version must
            # already be registered and must not have been retired (directly or
            # through a transitive dependency).  NULL means "no artifact change"
            # and is never checked against the catalog.  Registering/batching
            # does not yet take a usage right; that happens at the first
            # successful positive claim.
            artifact_refs = {
                op.name: op.artifact_version
                for op in spec.operations
                if op.artifact_version is not None
            }
            for op_name, version_id in artifact_refs.items():
                self._require_usable_artifact(conn, version_id, operation=op_name)
                dependency_blockers = [
                    item
                    for item in self._artifact_claim_blockers(conn, version_id)
                    if item.get("indirect")
                ]
                if dependency_blockers:
                    raise ApiError(
                        409,
                        "ARTIFACT_RETIRED",
                        "A transitive dependency of the pinned version is retired; "
                        "the version cannot be installed.",
                        {
                            "operation": op_name,
                            "target_version_id": version_id,
                            "blockers": dependency_blockers,
                        },
                    )

            if spec.oncall_group:
                self._group_row(conn, spec.oncall_group)
                if not spec.operations:
                    raise ApiError(
                        422,
                        "RESERVATION_BATCH_REQUIRES_OPERATIONS",
                        "A reservation-bound batch needs at least one operation/resource.",
                    )

            ts = self._now_iso()
            conn.execute(
                """
                INSERT INTO batches
                  (id, name, status, auto_complete, oncall_group, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    spec.name,
                    ACTIVE,
                    1 if spec.auto_complete else 0,
                    spec.oncall_group,
                    ts,
                    ts,
                ),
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
                       artifact_version, forward_status, compensation_status,
                       created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        op_id,
                        batch_id,
                        name,
                        op.resource_name,
                        position,
                        1 if op.compensatable else 0,
                        op.artifact_version,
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
        # Read-only: expiry is reflected lazily by display state and persisted
        # by the next write (claim/report/reservation query).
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
    # On-call groups and duty windows
    # ------------------------------------------------------------------

    def _group_row(
        self, conn: sqlite3.Connection, name: str, required: bool = True
    ) -> Optional[sqlite3.Row]:
        row = conn.execute(
            "SELECT * FROM oncall_groups WHERE name = ?", (name,)
        ).fetchone()
        if row is None and required:
            raise ApiError(
                404,
                "ONCALL_GROUP_NOT_FOUND",
                f"On-call group {name!r} is not configured.",
                {"oncall_group": name},
            )
        return row

    def configure_oncall_group(
        self, name: str, cfg: OncallGroupConfig
    ) -> dict[str, Any]:
        group_name = (cfg.name or name or "").strip()
        if not group_name:
            raise ApiError(422, "INVALID_ONCALL_GROUP", "On-call group name is required.")
        if "/" in group_name or len(group_name) > 128:
            raise ApiError(
                422, "INVALID_ONCALL_GROUP", "On-call group name must be path-safe."
            )
        windows = list(cfg.duty_windows or [])
        parsed_windows = [self._parse_duty_window(w) for w in windows]

        with self.transaction() as conn:
            existing = self._group_row(conn, group_name, required=False)
            if existing is None and not parsed_windows:
                raise ApiError(
                    422,
                    "DUTY_WINDOWS_REQUIRED",
                    "A new on-call group needs at least one duty window.",
                )
            if existing is None:
                reservation_limit = (
                    cfg.max_concurrent_reservations
                    if cfg.max_concurrent_reservations is not None
                    else 1
                )
                run_limit = (
                    cfg.max_concurrent_runs
                    if cfg.max_concurrent_runs is not None
                    else reservation_limit
                )
            else:
                reservation_limit = (
                    cfg.max_concurrent_reservations
                    if cfg.max_concurrent_reservations is not None
                    else existing["max_concurrent_reservations"]
                )
                run_limit = (
                    cfg.max_concurrent_runs
                    if cfg.max_concurrent_runs is not None
                    else existing["max_concurrent_runs"]
                )

            ts = self._now_iso()
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO oncall_groups
                      (name, max_concurrent_reservations, max_concurrent_runs,
                       created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (group_name, reservation_limit, run_limit, ts, ts),
                )
            else:
                conn.execute(
                    """
                    UPDATE oncall_groups
                       SET max_concurrent_reservations = ?, max_concurrent_runs = ?,
                           updated_at = ?
                     WHERE name = ?
                    """,
                    (reservation_limit, run_limit, ts, group_name),
                )

            if cfg.duty_windows is not None:
                # PUT semantics: a supplied schedule replaces the previous one,
                # so repeating the same PUT is idempotent.  Omitting the field
                # leaves the existing schedule untouched.
                conn.execute(
                    "DELETE FROM duty_windows WHERE group_name = ?", (group_name,)
                )
                for window in parsed_windows:
                    self._insert_duty_window(conn, group_name, window, ts)

            return self._group_detail(conn, group_name)

    def list_oncall_groups(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT name FROM oncall_groups ORDER BY name"
            ).fetchall()
            return [self._group_detail(conn, row["name"]) for row in rows]
        finally:
            conn.close()

    def get_oncall_group(self, name: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            self._group_row(conn, name)
            return self._group_detail(conn, name)
        finally:
            conn.close()

    def delete_oncall_group(self, name: str) -> dict[str, Any]:
        with self.transaction() as conn:
            self._group_row(conn, name)
            active = conn.execute(
                "SELECT COUNT(*) AS n FROM batch_reservations "
                "WHERE oncall_group = ? AND status = 'ACTIVE'",
                (name,),
            ).fetchone()["n"]
            if active:
                raise ApiError(
                    409,
                    "ONCALL_GROUP_IN_USE",
                    "Cancel or let active reservations end before deleting the group.",
                    {"active_reservations": active},
                )
            bound = conn.execute(
                "SELECT COUNT(*) AS n FROM batches WHERE oncall_group = ?", (name,)
            ).fetchone()["n"]
            if bound:
                raise ApiError(
                    409,
                    "ONCALL_GROUP_IN_USE",
                    "Batches are bound to this group; they must remain reservable.",
                    {"batches": bound},
                )
            conn.execute("DELETE FROM oncall_groups WHERE name = ?", (name,))
            return {"deleted": name}

    def _parse_duty_window(self, spec: DutyWindowSpec) -> dict[str, Any]:
        if spec.start is None or spec.end is None:
            raise ApiError(
                422,
                "INVALID_DUTY_WINDOW",
                "Each duty window needs a start and an end.",
            )
        iso_like = not self._looks_like_clock(spec.start) or not self._looks_like_clock(
            spec.end
        )
        if iso_like and not spec.days:
            try:
                start = utc_minute(spec.start, "window.start")
                end = utc_minute(spec.end, "window.end")
            except TimeParseError as exc:
                raise ApiError(422, "INVALID_DUTY_WINDOW", str(exc)) from exc
            if end <= start:
                raise ApiError(
                    422,
                    "INVALID_DUTY_WINDOW",
                    "A duty window must end after it starts.",
                    {"start": minute_iso(start), "end": minute_iso(end)},
                )
            return {"kind": "ONCE", "start_at": start, "end_at": end}

        start_clock = self._parse_clock(spec.start, "window.start")
        end_clock = self._parse_clock(spec.end, "window.end")
        days = self._parse_weekdays(spec.days)
        if not days:
            raise ApiError(
                422,
                "INVALID_DUTY_WINDOW",
                "A recurring duty window needs at least one weekday.",
            )
        if end_clock == start_clock:
            end_clock = start_clock + 24 * 60
        elif end_clock < start_clock:
            # 22:00-02:00 crosses midnight into the following day.
            end_clock += 24 * 60
        return {
            "kind": "WEEKLY",
            "weekdays": days,
            "start_clock": start_clock,
            "end_clock": end_clock,
        }

    @staticmethod
    def _looks_like_clock(value: Any) -> bool:
        if isinstance(value, str):
            return bool(re.fullmatch(r"\d{1,2}:\d{2}", value.strip()))
        return isinstance(value, int) and not isinstance(value, bool)

    def _parse_clock(self, value: Any, field: str) -> int:
        if isinstance(value, int) and not isinstance(value, bool):
            if 0 <= value < 24 * 60:
                return value
            raise ApiError(422, "INVALID_DUTY_WINDOW", f"{field} must be within a day.")
        if not isinstance(value, str):
            raise ApiError(422, "INVALID_DUTY_WINDOW", f"{field} must be HH:MM or minutes.")
        match = re.fullmatch(r"\s*(\d{1,2}):(\d{2})(?::(\d{2}))?\s*", value)
        if not match:
            raise ApiError(422, "INVALID_DUTY_WINDOW", f"{field} must be HH:MM.")
        hours, minutes = int(match.group(1)), int(match.group(2))
        seconds = int(match.group(3) or 0)
        if hours > 23 or minutes > 59 or seconds > 59:
            raise ApiError(422, "INVALID_DUTY_WINDOW", f"{field} is out of range.")
        total = hours * 60 + minutes
        if seconds:
            total += 1  # never under-book a partial minute
        return total

    def _parse_weekdays(self, days: Iterable[Any]) -> list[int]:
        parsed: set[int] = set()
        for day in days:
            if isinstance(day, int) and not isinstance(day, bool):
                if 0 <= day <= 6:
                    parsed.add(day)
                elif 7 <= day <= 24:  # 1=Monday..7=Sunday ISO style
                    parsed.add((day - 1) % 7)
                else:
                    raise ApiError(422, "INVALID_DUTY_WINDOW", f"Invalid weekday {day!r}.")
                continue
            if not isinstance(day, str):
                raise ApiError(422, "INVALID_DUTY_WINDOW", f"Invalid weekday {day!r}.")
            key = day.strip().lower()
            if key.isdigit():
                parsed.update(self._parse_weekdays([int(key)]))
            elif key in WEEKDAY_NAMES:
                parsed.add(WEEKDAY_NAMES[key])
            else:
                raise ApiError(422, "INVALID_DUTY_WINDOW", f"Invalid weekday {day!r}.")
        return sorted(parsed)

    def _insert_duty_window(
        self, conn: sqlite3.Connection, group_name: str, window: dict[str, Any], ts: str
    ) -> None:
        if window["kind"] == "ONCE":
            conn.execute(
                """
                INSERT INTO duty_windows
                  (group_name, kind, start_at, end_at, created_at)
                VALUES (?, 'ONCE', ?, ?, ?)
                """,
                (group_name, window["start_at"], window["end_at"], ts),
            )
        else:
            conn.execute(
                """
                INSERT INTO duty_windows
                  (group_name, kind, weekdays, start_clock, end_clock, created_at)
                VALUES (?, 'WEEKLY', ?, ?, ?, ?)
                """,
                (
                    group_name,
                    json.dumps(window["weekdays"]),
                    window["start_clock"],
                    window["end_clock"],
                    ts,
                ),
            )

    def _group_detail(self, conn: sqlite3.Connection, name: str) -> dict[str, Any]:
        group = self._group_row(conn, name)
        windows = []
        for row in conn.execute(
            "SELECT * FROM duty_windows WHERE group_name = ? ORDER BY id", (name,)
        ).fetchall():
            item: dict[str, Any] = {"kind": row["kind"]}
            if row["kind"] == "ONCE":
                item.update(
                    {
                        "start": minute_iso(row["start_at"]),
                        "end": minute_iso(row["end_at"]),
                        "start_minute": row["start_at"],
                        "end_minute": row["end_at"],
                    }
                )
            else:
                weekdays = json.loads(row["weekdays"] or "[]")
                item.update(
                    {
                        "weekdays": weekdays,
                        "weekday_names": [
                            WEEKDAY_CANONICAL[d] for d in weekdays if 0 <= d <= 6
                        ],
                        "start_clock": self._clock_text(row["start_clock"]),
                        "end_clock": self._clock_text(row["end_clock"] % (24 * 60)),
                        "overnight": row["end_clock"] > 24 * 60,
                    }
                )
            windows.append(item)

        active = conn.execute(
            "SELECT COUNT(*) AS n FROM batch_reservations "
            "WHERE oncall_group = ? AND status = 'ACTIVE'",
            (name,),
        ).fetchone()["n"]
        running = conn.execute(
            "SELECT COUNT(*) AS n FROM run_slots "
            "WHERE oncall_group = ? AND released_at IS NULL",
            (name,),
        ).fetchone()["n"]
        return {
            "name": group["name"],
            "oncall_group": group["name"],
            "duty_windows": windows,
            "max_concurrent_reservations": group["max_concurrent_reservations"],
            "reservation_limit": group["max_concurrent_reservations"],
            "max_concurrent_runs": group["max_concurrent_runs"],
            "run_limit": group["max_concurrent_runs"],
            "active_reservations": active,
            "running_batches": running,
            "created_at": group["created_at"],
            "updated_at": group["updated_at"],
        }

    @staticmethod
    def _clock_text(minutes: int) -> str:
        return f"{minutes // 60:02d}:{minutes % 60:02d}"

    # ------------------------------------------------------------------
    # Reservation calendar
    # ------------------------------------------------------------------

    def _expand_windows(
        self, conn: sqlite3.Connection, group_name: str, range_start: int, range_end: int
    ) -> list[tuple[int, int]]:
        """Expand the group's duty windows into concrete intervals in range."""

        if range_end <= range_start:
            return []
        intervals: list[tuple[int, int]] = []
        for row in conn.execute(
            "SELECT * FROM duty_windows WHERE group_name = ? ORDER BY id", (group_name,)
        ).fetchall():
            if row["kind"] == "ONCE":
                start = max(row["start_at"], range_start)
                end = min(row["end_at"], range_end)
                if start < end:
                    intervals.append((start, end))
                continue

            weekdays = set(json.loads(row["weekdays"] or "[]"))
            length = row["end_clock"] - row["start_clock"]
            if length <= 0:
                length += 24 * 60
            first_day = range_start // (24 * 60) - 1
            last_day = (range_end - 1) // (24 * 60)
            for day in range(first_day, last_day + 1):
                weekday = datetime.fromtimestamp(
                    day * 24 * 60 * 60, timezone.utc
                ).weekday()
                if weekday not in weekdays:
                    continue
                start = day * 24 * 60 + row["start_clock"]
                end = start + length
                start = max(start, range_start)
                end = min(end, range_end)
                if start < end:
                    intervals.append((start, end))
        return sorted(set(intervals))

    def _active_reservation_row(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM batch_reservations WHERE batch_id = ? AND status = 'ACTIVE'",
            (batch_id,),
        ).fetchone()

    def _latest_reservation_row(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM batch_reservations WHERE batch_id = ? "
            "ORDER BY version DESC LIMIT 1",
            (batch_id,),
        ).fetchone()

    def _reservation_resources(
        self, conn: sqlite3.Connection, reservation_id: str
    ) -> list[str]:
        return [
            row["resource_name"]
            for row in conn.execute(
                "SELECT resource_name FROM reservation_resources "
                "WHERE reservation_id = ? ORDER BY resource_name",
                (reservation_id,),
            ).fetchall()
        ]

    def _batch_resources(self, conn: sqlite3.Connection, batch_id: str) -> list[str]:
        return [
            row["resource_name"]
            for row in conn.execute(
                "SELECT resource_name FROM operations WHERE batch_id = ? "
                "ORDER BY position",
                (batch_id,),
            ).fetchall()
        ]

    def _expire_reservations(
        self, conn: sqlite3.Connection, now_minute_value: int, ts: str
    ) -> list[str]:
        """Mark EXPIRED only bookings that passed without a successful claim.

        A booking whose first claim already happened is CONSUMED; its booked
        interval still bounds new positive claims and drives display state, so
        it is never turned into EXPIRED here.
        """

        rows = conn.execute(
            "SELECT * FROM batch_reservations "
            "WHERE status = 'ACTIVE' AND end_at <= ?",
            (now_minute_value,),
        ).fetchall()
        batch_ids: list[str] = []
        for row in rows:
            if conn.execute(
                "SELECT 1 FROM run_slots WHERE reservation_id = ?", (row["id"],)
            ).fetchone():
                continue
            conn.execute(
                """
                UPDATE batch_reservations
                   SET status = ?, ended_at = ?, ended_reason = ?, updated_at = ?
                 WHERE id = ? AND status = 'ACTIVE'
                """,
                (RES_EXPIRED, ts, "reservation_window_ended", ts, row["id"]),
            )
            batch_ids.append(row["batch_id"])
            self._event(
                conn,
                row["batch_id"],
                None,
                "reservation_expired",
                {
                    "reservation_id": row["id"],
                    "oncall_group": row["oncall_group"],
                    "booked_start": row["start_iso"],
                    "booked_end": row["end_iso"],
                },
            )
        return batch_ids

    def _finish_reservation(
        self,
        conn: sqlite3.Connection,
        batch_id: str,
        status: str,
        reason: str,
        ts: str,
    ) -> Optional[sqlite3.Row]:
        active = self._active_reservation_row(conn, batch_id)
        if active is None:
            return None
        conn.execute(
            """
            UPDATE batch_reservations
               SET status = ?, ended_at = ?, ended_reason = ?, updated_at = ?
             WHERE id = ? AND status = 'ACTIVE'
            """,
            (status, ts, reason, ts, active["id"]),
        )
        return active

    def _reservation_required_error(
        self,
        code: str,
        message: str,
        batch: sqlite3.Row,
        reservation: Optional[sqlite3.Row] = None,
        now_minute_value: Optional[int] = None,
    ) -> ApiError:
        details: dict[str, Any] = {
            "batch_id": batch["id"],
            "oncall_group": batch["oncall_group"],
        }
        if now_minute_value is not None:
            details["now"] = minute_iso(now_minute_value)
        if reservation is not None:
            details.update(
                {
                    "reservation_id": reservation["id"],
                    "reservation_status": reservation["status"],
                    "booked_start": reservation["start_iso"],
                    "booked_end": reservation["end_iso"],
                }
            )
        return ApiError(409, code, message, details)

    def _parse_reservation_timing(
        self,
        req: ReservationCreate | ReservationUpdate,
        *,
        default_start: Optional[int] = None,
        default_end: Optional[int] = None,
        default_duration: Optional[int] = None,
    ) -> tuple[int, int, int]:
        start_minute = (
            utc_minute(req.start, "start")
            if req.start is not None
            else default_start
        )
        end_minute = (
            utc_minute(req.end, "end") if req.end is not None else default_end
        )
        if start_minute is None or end_minute is None:
            raise ApiError(
                422,
                "MISSING_RESERVATION_RANGE",
                "Provide both the acceptable start and end of the reservation range.",
            )
        if end_minute <= start_minute:
            raise ApiError(
                422,
                "INVALID_RESERVATION_RANGE",
                "The acceptable end must be after the acceptable start (minute precision).",
                {"start": minute_iso(start_minute), "end": minute_iso(end_minute)},
            )

        duration: Optional[int] = None
        if req.duration is not None:
            duration = duration_minutes(req.duration, "duration")
        elif req.duration_minutes is not None:
            duration = duration_minutes(req.duration_minutes, "duration_minutes")
        elif req.duration_seconds is not None:
            duration = duration_seconds(req.duration_seconds, "duration_seconds")
        if duration is None:
            duration = default_duration
        if duration is None:
            raise ApiError(
                422,
                "MISSING_DURATION",
                "Provide the expected duration (duration, duration_minutes or duration_seconds).",
            )
        return start_minute, end_minute, duration

    def _find_reservation_slot(
        self,
        conn: sqlite3.Connection,
        *,
        group_name: str,
        requested_start: int,
        requested_end: int,
        duration: int,
        resource_names: list[str],
        exclude_reservation_id: Optional[str] = None,
        now_minute_value: Optional[int] = None,
    ) -> Optional[tuple[int, int, list[tuple[int, int]]]]:
        group = self._group_row(conn, group_name)
        earliest = self._now_minute() if now_minute_value is None else now_minute_value
        windows = self._expand_windows(
            conn, group_name, max(earliest, requested_start), requested_end
        )

        placeholders = ",".join("?" for _ in resource_names) or "''"
        resource_rows = conn.execute(
            f"""
            SELECT r.start_at, r.end_at
              FROM batch_reservations r
              JOIN reservation_resources rr ON rr.reservation_id = r.id
             WHERE r.status IN ('ACTIVE', 'CONSUMED')
               AND rr.resource_name IN ({placeholders})
               AND r.id != ?
            """,
            (*resource_names, exclude_reservation_id or ""),
        ).fetchall()
        resource_intervals = [(row["start_at"], row["end_at"]) for row in resource_rows]

        group_rows = conn.execute(
            """
            SELECT start_at, end_at FROM batch_reservations
             WHERE status IN ('ACTIVE', 'CONSUMED') AND oncall_group = ? AND id != ?
            """,
            (group_name, exclude_reservation_id or ""),
        ).fetchall()
        group_intervals = [(row["start_at"], row["end_at"]) for row in group_rows]

        start = find_earliest_slot(
            earliest=earliest,
            request_start=requested_start,
            request_end=requested_end,
            duration=duration,
            windows=windows,
            resource_intervals=resource_intervals,
            group_intervals=group_intervals,
            group_limit=group["max_concurrent_reservations"],
        )
        if start is None:
            return None
        return start, start + duration, windows

    def create_reservation(
        self, batch_ref: str, req: Optional[ReservationCreate] = None
    ) -> dict[str, Any]:
        req = req or ReservationCreate()
        with self.transaction() as conn:
            ts = self._now_iso()
            now_min = self._now_minute()
            self._expire_reservations(conn, now_min, ts)

            batch = self._get_batch_row(conn, batch_ref)
            if not batch["oncall_group"]:
                raise ApiError(
                    409,
                    "RESERVATION_NOT_REQUIRED",
                    "This batch was created without an on-call group and runs without a reservation.",
                    {"batch_id": batch["id"]},
                )
            if batch["status"] in TERMINAL_BATCH_STATUSES:
                raise ApiError(
                    409,
                    "BATCH_ALREADY_ENDED",
                    "A finished batch cannot be reserved.",
                    {"batch_status": batch["status"]},
                )
            if req.oncall_group and req.oncall_group != batch["oncall_group"]:
                raise ApiError(
                    422,
                    "ONCALL_GROUP_MISMATCH",
                    "The reservation group must match the batch's configured on-call group.",
                    {"batch_group": batch["oncall_group"], "requested": req.oncall_group},
                )
            existing = self._active_reservation_row(conn, batch["id"])
            if existing is not None:
                raise ApiError(
                    409,
                    "RESERVATION_EXISTS",
                    "The batch already has a valid reservation; update or cancel it instead.",
                    {
                        "reservation_id": existing["id"],
                        "booked_start": existing["start_iso"],
                        "booked_end": existing["end_iso"],
                    },
                )
            if conn.execute(
                "SELECT 1 FROM run_slots WHERE batch_id = ? AND released_at IS NULL",
                (batch["id"],),
            ).fetchone():
                raise ApiError(
                    409,
                    "BATCH_ALREADY_CLAIMED",
                    "The batch already claimed execution; its reservation cannot be changed.",
                )

            try:
                requested_start, requested_end, duration = self._parse_reservation_timing(req)
            except TimeParseError as exc:
                raise ApiError(422, "INVALID_RESERVATION_TIME", str(exc)) from exc

            resources = self._batch_resources(conn, batch["id"])
            slot = self._find_reservation_slot(
                conn,
                group_name=batch["oncall_group"],
                requested_start=requested_start,
                requested_end=requested_end,
                duration=duration,
                resource_names=resources,
                now_minute_value=now_min,
            )
            if slot is None:
                raise ApiError(
                    409,
                    "NO_AVAILABLE_WINDOW",
                    "No contiguous slot of the requested duration fits the range, "
                    "the group's duty windows and the existing calendar.",
                    {
                        "batch_id": batch["id"],
                        "oncall_group": batch["oncall_group"],
                        "requested_start": minute_iso(requested_start),
                        "requested_end": minute_iso(requested_end),
                        "duration_minutes": duration,
                        "now": minute_iso(now_min),
                        "resources": resources,
                    },
                )
            start, end, windows = slot
            next_version = conn.execute(
                "SELECT COALESCE(MAX(version), 0) + 1 AS v FROM batch_reservations "
                "WHERE batch_id = ?",
                (batch["id"],),
            ).fetchone()["v"]
            reservation = self._insert_reservation(
                conn,
                batch=batch,
                req=req,
                version=next_version,
                requested_start=requested_start,
                requested_end=requested_end,
                duration=duration,
                start=start,
                end=end,
                resources=resources,
                ts=ts,
            )
            return {
                "reservation": reservation,
                "group": self._group_detail(conn, batch["oncall_group"]),
                "batch": self._batch_detail(conn, batch["id"]),
            }

    def _insert_reservation(
        self,
        conn: sqlite3.Connection,
        *,
        batch: sqlite3.Row,
        req: ReservationCreate | ReservationUpdate,
        version: int,
        requested_start: int,
        requested_end: int,
        duration: int,
        start: int,
        end: int,
        resources: list[str],
        ts: str,
    ) -> dict[str, Any]:
        reservation_id = new_id("resv")
        conn.execute(
            """
            INSERT INTO batch_reservations
              (id, batch_id, oncall_group, status, version, requested_start,
               requested_end, duration_minutes, start_at, end_at, start_iso,
               end_iso, created_at, updated_at)
            VALUES (?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                reservation_id,
                batch["id"],
                batch["oncall_group"],
                version,
                requested_start,
                requested_end,
                duration,
                start,
                end,
                minute_iso(start),
                minute_iso(end),
                ts,
                ts,
            ),
        )
        for resource in resources:
            conn.execute(
                "INSERT INTO reservation_resources (reservation_id, resource_name) "
                "VALUES (?, ?)",
                (reservation_id, resource),
            )
        self._event(
            conn,
            batch["id"],
            None,
            "reservation_created" if version == 1 else "reservation_updated",
            {
                "reservation_id": reservation_id,
                "oncall_group": batch["oncall_group"],
                "version": version,
                "booked_start": minute_iso(start),
                "booked_end": minute_iso(end),
                "duration_minutes": duration,
                "resources": resources,
            },
        )
        row = conn.execute(
            "SELECT * FROM batch_reservations WHERE id = ?", (reservation_id,)
        ).fetchone()
        return self._reservation_detail(conn, row)

    def update_reservation(
        self, batch_ref: str, req: Optional[ReservationUpdate] = None
    ) -> dict[str, Any]:
        req = req or ReservationUpdate()
        with self.transaction() as conn:
            ts = self._now_iso()
            now_min = self._now_minute()
            self._expire_reservations(conn, now_min, ts)

            batch = self._get_batch_row(conn, batch_ref)
            if batch["status"] in TERMINAL_BATCH_STATUSES:
                raise ApiError(
                    409, "BATCH_ALREADY_ENDED", "A finished batch cannot be rebooked."
                )
            if conn.execute(
                "SELECT 1 FROM run_slots WHERE batch_id = ? AND released_at IS NULL",
                (batch["id"],),
            ).fetchone():
                raise ApiError(
                    409,
                    "BATCH_ALREADY_CLAIMED",
                    "The batch already started running; its reservation cannot be changed.",
                    {"batch_id": batch["id"]},
                )
            active = self._active_reservation_row(conn, batch["id"])
            if active is None:
                raise ApiError(
                    409,
                    "NO_ACTIVE_RESERVATION",
                    "The batch has no valid reservation to update.",
                    {"batch_id": batch["id"], "oncall_group": batch["oncall_group"]},
                )
            if req.oncall_group and req.oncall_group != batch["oncall_group"]:
                raise ApiError(
                    422,
                    "ONCALL_GROUP_MISMATCH",
                    "Changing the on-call group of an existing batch is not supported.",
                    {"batch_group": batch["oncall_group"], "requested": req.oncall_group},
                )

            try:
                requested_start, requested_end, duration = self._parse_reservation_timing(
                    req,
                    default_start=active["requested_start"],
                    default_end=active["requested_end"],
                    default_duration=active["duration_minutes"],
                )
            except TimeParseError as exc:
                raise ApiError(422, "INVALID_RESERVATION_TIME", str(exc)) from exc

            resources = self._batch_resources(conn, batch["id"])
            slot = self._find_reservation_slot(
                conn,
                group_name=batch["oncall_group"],
                requested_start=requested_start,
                requested_end=requested_end,
                duration=duration,
                resource_names=resources,
                exclude_reservation_id=active["id"],
                now_minute_value=now_min,
            )
            if slot is None:
                # Nothing has been written yet; the original booking is intact.
                raise ApiError(
                    409,
                    "NO_AVAILABLE_WINDOW",
                    "The requested change has no feasible slot; the existing reservation is unchanged.",
                    {
                        "reservation_id": active["id"],
                        "current_booked_start": active["start_iso"],
                        "current_booked_end": active["end_iso"],
                        "requested_start": minute_iso(requested_start),
                        "requested_end": minute_iso(requested_end),
                        "duration_minutes": duration,
                    },
                )
            start, end, _ = slot

            # Mark the old version superseded and insert the new one in one
            # transaction so a crash never leaves the batch double-booked.
            conn.execute(
                """
                UPDATE batch_reservations
                   SET status = ?, ended_at = ?, ended_reason = 'superseded', updated_at = ?
                 WHERE id = ? AND status = 'ACTIVE'
                """,
                (RES_SUPERSEDED, ts, ts, active["id"]),
            )
            next_version = conn.execute(
                "SELECT COALESCE(MAX(version), 0) + 1 AS v FROM batch_reservations "
                "WHERE batch_id = ?",
                (batch["id"],),
            ).fetchone()["v"]
            reservation = self._insert_reservation(
                conn,
                batch=batch,
                req=req,
                version=next_version,
                requested_start=requested_start,
                requested_end=requested_end,
                duration=duration,
                start=start,
                end=end,
                resources=resources,
                ts=ts,
            )
            self._event(
                conn,
                batch["id"],
                None,
                "reservation_moved",
                {
                    "previous_reservation_id": active["id"],
                    "reservation_id": reservation["id"],
                    "previous_booked_start": active["start_iso"],
                    "previous_booked_end": active["end_iso"],
                },
            )
            return {
                "reservation": reservation,
                "previous_reservation_id": active["id"],
                "batch": self._batch_detail(conn, batch["id"]),
            }

    def cancel_reservation(self, batch_ref: str) -> dict[str, Any]:
        with self.transaction() as conn:
            ts = self._now_iso()
            now_min = self._now_minute()
            self._expire_reservations(conn, now_min, ts)
            batch = self._get_batch_row(conn, batch_ref)
            if conn.execute(
                "SELECT 1 FROM run_slots WHERE batch_id = ? AND released_at IS NULL",
                (batch["id"],),
            ).fetchone():
                raise ApiError(
                    409,
                    "BATCH_ALREADY_CLAIMED",
                    "The batch already started running; its reservation cannot be cancelled.",
                )
            active = self._finish_reservation(
                conn, batch["id"], RES_CANCELLED, "cancelled", ts
            )
            if active is None:
                raise ApiError(
                    409,
                    "NO_ACTIVE_RESERVATION",
                    "The batch has no valid reservation to cancel.",
                    {"batch_id": batch["id"]},
                )
            self._event(
                conn,
                batch["id"],
                None,
                "reservation_cancelled",
                {"reservation_id": active["id"], "version": active["version"]},
            )
            return {
                "cancelled_reservation_id": active["id"],
                "batch": self._batch_detail(conn, batch["id"]),
            }

    def get_reservation(self, batch_ref: str) -> dict[str, Any]:
        with self.transaction() as conn:
            self._expire_reservations(conn, self._now_minute(), self._now_iso())
            batch = self._get_batch_row(conn, batch_ref)
            rows = conn.execute(
                "SELECT * FROM batch_reservations WHERE batch_id = ? "
                "ORDER BY version ASC",
                (batch["id"],),
            ).fetchall()
            return {
                "batch_id": batch["id"],
                "oncall_group": batch["oncall_group"],
                "reservation_required": bool(batch["oncall_group"]),
                "active": self._reservation_detail(conn, rows[-1])
                if rows and rows[-1]["status"] == RES_ACTIVE
                else None,
                "current": self._reservation_detail(conn, rows[-1]) if rows else None,
                "history": [self._reservation_detail(conn, row) for row in rows],
                "run_slot": self._run_slot(conn, batch["id"]),
                **self.current_time(),
            }

    def list_reservations(
        self,
        group: Optional[str] = None,
        include_ended: bool = True,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            self._expire_reservations(conn, self._now_minute(), self._now_iso())
            clauses = []
            params: list[Any] = []
            if group:
                clauses.append("oncall_group = ?")
                params.append(group)
            if not include_ended:
                clauses.append("status IN ('ACTIVE', 'CONSUMED')")
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM batch_reservations {where} "
                "ORDER BY start_at, batch_id LIMIT ?",
                tuple(params),
            ).fetchall()
            return [self._reservation_detail(conn, row) for row in rows]

    def _run_slot(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[dict[str, Any]]:
        row = conn.execute(
            "SELECT * FROM run_slots WHERE batch_id = ? ORDER BY acquired_at DESC LIMIT 1",
            (batch_id,),
        ).fetchone()
        if row is None:
            return None
        item = _row_to_dict(row) or {}
        item["active"] = row["released_at"] is None
        item["occupied"] = row["released_at"] is None
        return item

    def _reservation_detail(
        self, conn: sqlite3.Connection, row: sqlite3.Row
    ) -> dict[str, Any]:
        now_min = self._now_minute()
        batch = self._get_batch_row(conn, row["batch_id"])
        slot = self._run_slot(conn, row["batch_id"])
        started = slot is not None
        ended = batch["status"] in TERMINAL_BATCH_STATUSES

        if row["status"] == RES_CANCELLED:
            state = RS_CANCELLED
        elif row["status"] == RES_SUPERSEDED:
            state = RS_SUPERSEDED
        elif ended:
            state = RS_ENDED
        elif started and now_min >= row["end_at"]:
            state = RS_RUNNING_OVERDUE
        elif started:
            state = RS_RUNNING
        elif row["status"] == RES_EXPIRED:
            state = RS_RESERVATION_EXPIRED
        elif row["status"] == RES_ACTIVE and now_min < row["start_at"]:
            state = RS_BOOKED_NOT_STARTED
        elif row["status"] == RES_ACTIVE and now_min < row["end_at"]:
            state = RS_BOOKED_IN_WINDOW
        elif row["status"] == RES_ACTIVE:
            state = RS_RESERVATION_EXPIRED
        elif row["status"] == RES_ENDED:
            state = RS_ENDED
        else:
            state = row["status"]

        # Operators want a stable lifecycle flag apart from the batch status.
        bookable = (
            row["status"] == RES_ACTIVE
            and now_min < row["end_at"]
            and not ended
            and not started
        )
        in_window = row["start_at"] <= now_min < row["end_at"]
        remaining = max(0, row["end_at"] - max(now_min, row["start_at"]))
        # Computed rather than persisted: a read may happen before any write
        # path has had a chance to persist the EXPIRED transition.
        valid = row["status"] == RES_CONSUMED or (
            row["status"] == RES_ACTIVE and now_min < row["end_at"] and not ended
        )
        return {
            "id": row["id"],
            "reservation_id": row["id"],
            "batch_id": row["batch_id"],
            "oncall_group": row["oncall_group"],
            "status": row["status"],
            "state": state,
            "reservation_state": state,
            "booked_not_run": (
                row["status"] == RES_ACTIVE and not started and not ended
            ),
            "expired_without_run": row["status"] == RES_EXPIRED,
            "running": started and not ended,
            "running_past_window": started and not ended and now_min >= row["end_at"],
            "finished": ended,
            "version": row["version"],
            "valid": valid,
            "bookable": bookable,
            "started": started,
            "in_window_now": in_window,
            "booked_start": row["start_iso"],
            "booked_end": row["end_iso"],
            "start": row["start_iso"],
            "end": row["end_iso"],
            "start_minute": row["start_at"],
            "end_minute": row["end_at"],
            "requested_start": minute_iso(row["requested_start"]),
            "requested_end": minute_iso(row["requested_end"]),
            "duration_minutes": row["duration_minutes"],
            "remaining_minutes": remaining,
            "resources": self._reservation_resources(conn, row["id"]),
            "run_slot": slot,
            "batch_status": batch["status"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "ended_at": row["ended_at"],
            "ended_reason": row["ended_reason"],
            **self.current_time(),
        }

    def group_availability(self, group: str, days: int = 7) -> dict[str, Any]:
        with self.transaction() as conn:
            self._expire_reservations(conn, self._now_minute(), self._now_iso())
            detail = self._group_detail(conn, group)
            now_min = self._now_minute()
            horizon = now_min + max(1, min(days, 30)) * 24 * 60
            windows = self._expand_windows(conn, group, now_min, horizon)
            rows = conn.execute(
                """
                SELECT r.* FROM batch_reservations r
                 WHERE r.oncall_group = ?
                   AND (r.status = 'ACTIVE' OR r.status = 'CONSUMED')
                   AND (
                        r.end_at > ?
                        OR EXISTS (SELECT 1 FROM run_slots s
                                    WHERE s.reservation_id = r.id
                                      AND s.released_at IS NULL)
                   )
                 ORDER BY r.start_at
                """,
                (group, now_min),
            ).fetchall()
            detail.update(
                {
                    "now": minute_iso(now_min),
                    "now_minute": now_min,
                    "horizon_minutes": horizon,
                    "upcoming_duty_windows": [
                        {"start": minute_iso(start), "end": minute_iso(end)}
                        for start, end in windows
                    ],
                    "booked_reservations": [
                        self._reservation_detail(conn, row) for row in rows
                    ],
                }
            )
            return detail

    # ------------------------------------------------------------------
    # Reservation enforcement during claims
    # ------------------------------------------------------------------

    def _reservation_gate(
        self,
        conn: sqlite3.Connection,
        batch: sqlite3.Row,
        op: sqlite3.Row,
        ts: str,
        now_min: Optional[int] = None,
    ) -> dict[str, Any]:
        """Validate the reservation and acquire the run slot on first claim.

        Returns a small snapshot used in audit events.  Raises ApiError when a
        reservation-bound batch tries to claim outside its booked window.
        """

        group_name = batch["oncall_group"]
        now_min = self._now_minute() if now_min is None else now_min
        self._expire_reservations(conn, now_min, ts)

        reservation = self._latest_reservation_row(conn, batch["id"])
        if reservation is None or reservation["status"] in {
            RES_CANCELLED,
            RES_SUPERSEDED,
            RES_ENDED,
        }:
            raise self._reservation_required_error(
                "RESERVATION_REQUIRED",
                "This batch requires a valid reservation before its operations can be claimed.",
                batch,
                reservation,
                now_min,
            )
        if reservation["status"] == RES_EXPIRED:
            raise self._reservation_required_error(
                "RESERVATION_EXPIRED",
                "The booked window passed without a successful claim; rebook before claiming.",
                batch,
                reservation,
                now_min,
            )
        if now_min < reservation["start_at"]:
            raise self._reservation_required_error(
                "RESERVATION_NOT_STARTED",
                "The reserved maintenance window has not started yet.",
                batch,
                reservation,
                now_min,
            )
        if now_min >= reservation["end_at"]:
            raise self._reservation_required_error(
                "RESERVATION_WINDOW_ENDED",
                "The reservation window has ended; no new forward claim is allowed.",
                batch,
                reservation,
                now_min,
            )

        slot = self._run_slot(conn, batch["id"])
        if slot is not None and slot["active"]:
            return {
                "reservation_id": reservation["id"],
                "reservation_status": reservation["status"],
                "run_slot_id": slot["id"],
                "run_slot_acquired": False,
            }
        if reservation["status"] not in RESERVATION_BLOCKING_STATES:
            raise self._reservation_required_error(
                "RESERVATION_REQUIRED",
                "No valid reservation remains for this batch.",
                batch,
                reservation,
                now_min,
            )

        # Defensive re-check: a valid booking covering any of this batch's
        # resources must not overlap ours in the current minute.
        resources = self._batch_resources(conn, batch["id"])
        placeholders = ",".join("?" for _ in resources) or "''"
        conflict = conn.execute(
            f"""
            SELECT r.*
              FROM batch_reservations r
              JOIN reservation_resources rr ON rr.reservation_id = r.id
             WHERE r.status IN ('ACTIVE', 'CONSUMED') AND r.id != ?
               AND rr.resource_name IN ({placeholders})
               AND r.start_at < ? AND r.end_at > ?
             LIMIT 1
            """,
            (reservation["id"], *resources, reservation["end_at"], reservation["start_at"]),
        ).fetchone()
        if conflict is not None:
            raise ApiError(
                409,
                "RESERVATION_CONFLICT",
                "Another valid reservation for the same resource overlaps this window.",
                {
                    "reservation_id": reservation["id"],
                    "conflicting_reservation_id": conflict["id"],
                    "resource_names": resources,
                },
            )

        group = self._group_row(conn, group_name)
        running = conn.execute(
            "SELECT COUNT(*) AS n FROM run_slots "
            "WHERE oncall_group = ? AND released_at IS NULL",
            (group_name,),
        ).fetchone()["n"]
        # A batch whose booking has passed may still finish reporting, but it
        # cannot take a first run slot once the group is at its actual run cap.
        if running >= group["max_concurrent_runs"]:
            raise ApiError(
                409,
                "GROUP_RUN_LIMIT_REACHED",
                "The on-call group already uses all of its concurrent run slots.",
                {
                    "oncall_group": group_name,
                    "max_concurrent_runs": group["max_concurrent_runs"],
                    "running_batches": running,
                    "reservation_id": reservation["id"],
                },
            )

        slot_id = new_id("run")
        conn.execute(
            """
            INSERT INTO run_slots
              (id, batch_id, oncall_group, reservation_id, acquired_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (slot_id, batch["id"], group_name, reservation["id"], ts),
        )
        if reservation["status"] == RES_ACTIVE:
            # The first successful claim turns the valid booking into
            # CONSUMED; the booked interval keeps bounding further claims.
            conn.execute(
                """
                UPDATE batch_reservations
                   SET status = ?, updated_at = ?
                 WHERE id = ? AND status = 'ACTIVE'
                """,
                (RES_CONSUMED, ts, reservation["id"]),
            )
        self._event(
            conn,
            batch["id"],
            op["id"],
            "run_slot_acquired",
            {
                "run_slot_id": slot_id,
                "reservation_id": reservation["id"],
                "oncall_group": group_name,
                "max_concurrent_runs": group["max_concurrent_runs"],
            },
        )
        return {
            "reservation_id": reservation["id"],
            "reservation_status": RES_CONSUMED,
            "run_slot_id": slot_id,
            "run_slot_acquired": True,
        }

    def _reservation_claim_blocker(
        self, conn: sqlite3.Connection, batch: sqlite3.Row, now_min: int
    ) -> Optional[ApiError]:
        """Read-only version of the reservation gate used for explanations."""

        group_name = batch["oncall_group"]
        if not group_name:
            return None
        self._expire_reservations(conn, now_min, self._now_iso())
        reservation = self._latest_reservation_row(conn, batch["id"])
        if reservation is None or reservation["status"] in {
            RES_CANCELLED,
            RES_SUPERSEDED,
            RES_ENDED,
        }:
            return self._reservation_required_error(
                "RESERVATION_REQUIRED",
                "This batch requires a valid reservation before its operations can be claimed.",
                batch,
                reservation,
                now_min,
            )
        if reservation["status"] == RES_EXPIRED:
            return self._reservation_required_error(
                "RESERVATION_EXPIRED",
                "The booked window passed without a successful claim; rebook before claiming.",
                batch,
                reservation,
                now_min,
            )
        if now_min < reservation["start_at"]:
            return self._reservation_required_error(
                "RESERVATION_NOT_STARTED",
                "The reserved maintenance window has not started yet.",
                batch,
                reservation,
                now_min,
            )
        if now_min >= reservation["end_at"]:
            return self._reservation_required_error(
                "RESERVATION_WINDOW_ENDED",
                "The reservation window has ended; no new forward claim is allowed.",
                batch,
                reservation,
                now_min,
            )
        group = self._group_row(conn, group_name)
        running = conn.execute(
            "SELECT COUNT(*) AS n FROM run_slots "
            "WHERE oncall_group = ? AND released_at IS NULL",
            (group_name,),
        ).fetchone()["n"]
        if self._run_slot(conn, batch["id"]) is None and running >= group[
            "max_concurrent_runs"
        ]:
            return ApiError(
                409,
                "GROUP_RUN_LIMIT_REACHED",
                "The on-call group already uses all of its concurrent run slots.",
                {
                    "oncall_group": group_name,
                    "max_concurrent_runs": group["max_concurrent_runs"],
                    "running_batches": running,
                    "reservation_id": reservation["id"],
                },
            )
        return None

    def forward_claim_blocker(
        self, batch_ref: str, op_ref: str
    ) -> Optional[dict[str, Any]]:
        """Explain why a DAG-ready operation currently cannot be claimed."""

        with self.transaction() as conn:
            batch = self._get_batch_row(conn, batch_ref)
            # Surface staged-rollout gating before reservation explanations.
            stage = self._stage_for_batch(conn, batch["id"])
            if stage is not None:
                plan = self._get_plan_row(conn, stage["plan_id"])
                if plan["status"] != PLAN_ACTIVE or stage["status"] != STAGE_ACTIVE:
                    code = (
                        "ROLLOUT_PLAN_FORWARD_CLOSED"
                        if plan["status"] != PLAN_ACTIVE
                        else "STAGE_NOT_ACTIVE"
                    )
                    return {
                        "code": code,
                        "message": (
                            "The rollout plan is rolling back or closed."
                            if plan["status"] != PLAN_ACTIVE
                            else "Only the current active stage may take new forward claims."
                        ),
                        "details": {
                            "rollout_plan_id": plan["id"],
                            "plan_status": plan["status"],
                            "stage_no": stage["stage_no"],
                            "stage_status": stage["status"],
                        },
                    }
            error = self._reservation_claim_blocker(
                conn, batch, self._now_minute()
            )
            if error is None:
                return None
            return {
                "code": error.code,
                "message": error.message,
                "details": error.details,
            }

    # ------------------------------------------------------------------
    # Forward execution claims and reports
    # ------------------------------------------------------------------

    def _record_artifact_claim(
        self,
        conn: sqlite3.Connection,
        batch: sqlite3.Row,
        op: sqlite3.Row,
        attempt_id: str,
        ts: str,
    ) -> dict[str, Any]:
        """Take the usage right at a new successful claim, not at booking time."""

        original_version = self._effective_version_id(conn, op["resource_name"])
        conn.execute(
            """
            INSERT INTO artifact_claims
              (attempt_id, batch_id, operation_id, target_version_id,
               original_version_id, claimed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                attempt_id,
                batch["id"],
                op["id"],
                op["artifact_version"],
                original_version,
                ts,
            ),
        )
        self._event(
            conn,
            batch["id"],
            op["id"],
            "artifact_usage_acquired",
            {
                "attempt_id": attempt_id,
                "resource_name": op["resource_name"],
                "target_version_id": op["artifact_version"],
                "original_version_id": original_version,
            },
        )
        return {
            "resource_name": op["resource_name"],
            "target_version_id": op["artifact_version"],
            "original_version_id": original_version,
            "protected": True,
        }

    def claim_forward(
        self, batch_ref: str, op_ref: str, req: Optional[ClaimRequest] = None
    ) -> dict[str, Any]:
        req = req or ClaimRequest()
        with self.transaction() as conn:
            now_min = self._now_minute()
            ts = self._now_iso()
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
                    # A replayed claim must never re-acquire a usage right.
                    return self._claim_response(conn, batch["id"], existing["id"], idempotent=True)

            # A batch governed by a staged rollout plan may only take new
            # forward claims while it is the plan's current active stage.  Run
            # this before the generic batch-status check so callers get the
            # plan-specific reason while the plan is rolling back.
            self._plan_forward_claim_gate(conn, batch)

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

            # A new install may not use a retired version, and that prohibition
            # also applies to retired transitive dependencies.  A version that
            # was retired *after* a successful claim keeps today's usage right;
            # only new claims are turned away.
            if op["artifact_version"]:
                artifact_blockers = self._artifact_claim_blockers(
                    conn, op["artifact_version"]
                )
                if artifact_blockers:
                    raise ApiError(
                        409,
                        "ARTIFACT_RETIRED",
                        "The target artifact version, or one of its dependencies, "
                        "is retired and cannot be installed by a new claim.",
                        {
                            "operation": op["name"],
                            "target_version_id": op["artifact_version"],
                            "blockers": artifact_blockers,
                        },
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

            ts = self._now_iso()
            reservation_snapshot: Optional[dict[str, Any]] = None
            if batch["oncall_group"]:
                # A reservation-bound batch may take new positive claims only
                # inside its own booked window; the first such claim consumes
                # one actual run slot of the on-call group.
                reservation_snapshot = self._reservation_gate(
                    conn, batch, op, ts, now_min=now_min
                )

            lock = conn.execute(
                "SELECT * FROM resource_locks WHERE resource_name = ? AND released_at IS NULL",
                (op["resource_name"],),
            ).fetchone()
            # A plan member batch already holds a PLAN_RESERVED row for each of
            # its resources; the first real claim converts that reservation
            # into a normal HELD lock instead of inserting a second row.
            plan_reservation_held = False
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
            if lock is not None and lock["operation_id"] == op["id"] and lock["status"] == LOCK_PLAN_RESERVED:
                plan_reservation_held = True

            attempt_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS n FROM operation_attempts WHERE operation_id = ?",
                (op["id"],),
            ).fetchone()["n"]
            attempt_id = req.attempt_id or new_id("att")
            if req.attempt_id and conn.execute(
                "SELECT 1 FROM operation_attempts WHERE id = ?", (attempt_id,)
            ).fetchone():
                raise ApiError(409, "ATTEMPT_ID_IN_USE", "Attempt id already exists.")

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
                if plan_reservation_held:
                    conn.execute(
                        "UPDATE resource_locks SET status = 'HELD' "
                        "WHERE resource_name = ? AND operation_id = ? AND released_at IS NULL",
                        (op["resource_name"], op["id"]),
                    )
                else:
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
            # Only a *new* successful positive claim takes a usage right.  The
            # target version is the one pinned at batch creation; the original
            # is the resource's most recently confirmed effective version.
            artifact_claim = None
            if op["artifact_version"]:
                artifact_claim = self._record_artifact_claim(conn, batch, op, attempt_id, ts)
            self._event(
                conn,
                batch["id"],
                op["id"],
                "forward_claimed",
                {"attempt_id": attempt_id, "executor_ref": req.executor_ref},
            )
            response = self._claim_response(conn, batch["id"], attempt_id, status_code=201)
            if artifact_claim is not None:
                response["artifact_usage"] = artifact_claim
            return response

    def report_forward(self, attempt_id: str, req: ReportRequest) -> dict[str, Any]:
        outcome = parse_forward_outcome(req)
        with self.transaction() as conn:
            self._expire_reservations(conn, self._now_minute(), self._now_iso())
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

            ts = self._now_iso()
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
                plan_stage = self._stage_for_batch(conn, attempt["batch_id"])
                if plan_stage is not None:
                    # An explicit not-executed inside a plan starts the
                    # whole-plan rollback, not a single-batch one.
                    self._begin_plan_rollback(
                        conn,
                        plan_stage["plan_id"],
                        reason="operation_reported_not_executed",
                        requested_by=None,
                        ts=ts,
                    )
                else:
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
            # Member batches of a rollout plan cannot be terminated directly.
            self._plan_guard_batch_action(conn, batch["id"], "terminate")
            if batch["status"] in TERMINAL_BATCH_STATUSES:
                raise ApiError(
                    409,
                    "BATCH_ALREADY_ENDED",
                    "Finished batch cannot be terminated; its resources are already released.",
                    {"batch_status": batch["status"]},
                )
            ts = self._now_iso()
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
            # A plan member batch completes via the plan's health flow, never
            # through the standalone batch completion endpoint.
            self._plan_guard_batch_action(conn, batch["id"], "complete")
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
            ts = self._now_iso()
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
        self._release_run_slot(conn, batch_id, ts, "batch_completed")
        self._close_active_reservation(conn, batch_id, ts, "batch_completed")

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
        self._release_run_slot(conn, batch_id, ts, "batch_closed")
        self._close_active_reservation(conn, batch_id, ts, "batch_closed")
        self._event(
            conn,
            batch_id,
            None,
            "batch_closed",
            {"closure_kind": kind, "status": status},
        )

    def _release_run_slot(
        self, conn: sqlite3.Connection, batch_id: str, ts: str, reason: str
    ) -> None:
        """The actual run slot is freed only when the batch itself ends."""

        rows = conn.execute(
            "SELECT id FROM run_slots WHERE batch_id = ? AND released_at IS NULL",
            (batch_id,),
        ).fetchall()
        for row in rows:
            conn.execute(
                "UPDATE run_slots SET released_at = ?, release_reason = ? WHERE id = ?",
                (ts, reason, row["id"]),
            )
            self._event(
                conn,
                batch_id,
                None,
                "run_slot_released",
                {"run_slot_id": row["id"], "reason": reason},
            )

    def _close_active_reservation(
        self, conn: sqlite3.Connection, batch_id: str, ts: str, reason: str
    ) -> None:
        """End any still-valid booking now that the batch itself has ended.

        Both an unused ACTIVE booking and a CONSUMED one (already claimed) stop
        occupying the calendar at that point; the row stays as history.
        """

        rows = conn.execute(
            "SELECT * FROM batch_reservations "
            "WHERE batch_id = ? AND status IN ('ACTIVE', 'CONSUMED')",
            (batch_id,),
        ).fetchall()
        for row in rows:
            conn.execute(
                """
                UPDATE batch_reservations
                   SET status = ?, ended_at = ?, ended_reason = ?, updated_at = ?
                 WHERE id = ? AND status IN ('ACTIVE', 'CONSUMED')
                """,
                (RES_ENDED, ts, reason, ts, row["id"]),
            )
            self._event(
                conn,
                batch_id,
                None,
                "reservation_ended",
                {"reservation_id": row["id"], "reason": reason},
            )

    def _release_locks(self, conn: sqlite3.Connection, batch_id: str, ts: str) -> None:
        conn.execute(
            "UPDATE resource_locks SET released_at = ? WHERE batch_id = ? AND released_at IS NULL",
            (ts, batch_id),
        )

    def _reconcile(self, conn: sqlite3.Connection, batch_id: str, ts: str) -> None:
        batch = self._get_batch_row(conn, batch_id)
        plan_stage = self._stage_for_batch(conn, batch_id)
        if plan_stage is not None:
            # Plan member batches are driven by the plan state machine: the
            # standalone auto-complete and rollback closure must not fire, or
            # resources would be released before the plan allows it.
            self._reconcile_rollout_plan(conn, plan_stage["plan_id"], ts)
            return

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

            # In a plan rollback, later stages must be disposed first.
            self._plan_rollback_gate(conn, batch["id"])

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
            ts = self._now_iso()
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

            ts = self._now_iso()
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

            ts = self._now_iso()
            if attempt is not None:
                self._apply_compensation_report(conn, attempt, outcome, req, ts)
                resolved_attempt_id = attempt["id"]
            else:
                # A brand-new direct record is itself a new disposal action and
                # must respect the plan's back-to-front rollback order.
                self._plan_rollback_gate(conn, batch["id"])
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
            # Plan rollback disposes stages back-to-front.
            self._plan_rollback_gate(conn, batch["id"])
            if op["compensation_status"] == COMP_MANUAL_RESTORED:
                return self._batch_detail(conn, batch["id"])
            if op["compensation_status"] == COMP_RESIDUAL_ACCEPTED:
                raise ApiError(
                    409,
                    "RESIDUAL_ALREADY_ACCEPTED",
                    "Residual was accepted; retain that decision or create a new audited remediation batch.",
                )
            self._manual_gate(conn, op)
            ts = self._now_iso()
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
            # Plan rollback disposes stages back-to-front.
            self._plan_rollback_gate(conn, batch["id"])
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

            ts = self._now_iso()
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
    # Artifact catalog: registration, retirement, simulated reclamation
    # ------------------------------------------------------------------
    #
    # The service only simulates the artifact store.  A registered version id
    # is never reusable.  Retirement forbids *new* installs (directly or via a
    # transitive dependency) but never revokes a usage right already taken by
    # a successful claim.  Protection is *derived* from live batch/attempt
    # state on every read, so it survives process restarts and cannot be
    # dropped by replaying a claim or a report.

    def _artifact_row(
        self, conn: sqlite3.Connection, version_id: str
    ) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM artifacts WHERE version_id = ?", (version_id,)
        ).fetchone()

    def _require_artifact(
        self, conn: sqlite3.Connection, version_id: str
    ) -> sqlite3.Row:
        row = self._artifact_row(conn, version_id)
        if row is None:
            raise ApiError(
                404,
                "ARTIFACT_NOT_FOUND",
                f"Artifact version {version_id!r} is not registered.",
                {"version_id": version_id},
            )
        return row

    @staticmethod
    def _artifact_is_retired(row: sqlite3.Row) -> bool:
        return row["retired_at"] is not None or row["reclaimed_at"] is not None

    def _require_usable_artifact(
        self,
        conn: sqlite3.Connection,
        version_id: str,
        *,
        operation: Optional[str] = None,
    ) -> sqlite3.Row:
        row = self._require_artifact(conn, version_id)
        if self._artifact_is_retired(row):
            raise ApiError(
                409,
                "ARTIFACT_RETIRED",
                "A retired artifact version cannot be used by a new install.",
                {
                    "version_id": version_id,
                    "operation": operation,
                    "retired_at": row["retired_at"],
                    "reclaimed_at": row["reclaimed_at"],
                },
            )
        return row

    def _artifact_direct_dependencies(
        self, conn: sqlite3.Connection, version_id: str
    ) -> list[str]:
        return [
            row["depends_on_version_id"]
            for row in conn.execute(
                "SELECT depends_on_version_id FROM artifact_dependencies "
                "WHERE version_id = ? ORDER BY depends_on_version_id",
                (version_id,),
            ).fetchall()
        ]

    def _artifact_transitive_dependencies(
        self, conn: sqlite3.Connection, version_id: str
    ) -> list[str]:
        seen: set[str] = set()
        stack = list(self._artifact_direct_dependencies(conn, version_id))
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            stack.extend(self._artifact_direct_dependencies(conn, current))
        return sorted(seen)

    def _artifact_direct_dependents(
        self, conn: sqlite3.Connection, version_id: str
    ) -> list[str]:
        return [
            row["version_id"]
            for row in conn.execute(
                "SELECT version_id FROM artifact_dependencies "
                "WHERE depends_on_version_id = ? ORDER BY version_id",
                (version_id,),
            ).fetchall()
        ]

    def _artifact_claim_blockers(
        self, conn: sqlite3.Connection, version_id: str
    ) -> list[dict[str, Any]]:
        """Why a version cannot be installed by a *new* claim.

        Includes transitive dependencies: a new install must not pull in a
        retired version indirectly.
        """

        row = self._artifact_row(conn, version_id)
        if row is None:
            return [
                {
                    "version_id": version_id,
                    "reason": "not_registered",
                    "indirect": False,
                }
            ]
        blockers: list[dict[str, Any]] = []
        if self._artifact_is_retired(row):
            blockers.append(
                {
                    "version_id": version_id,
                    "reason": "reclaimed" if row["reclaimed_at"] else "retired",
                    "indirect": False,
                    "retired_at": row["retired_at"],
                    "reclaimed_at": row["reclaimed_at"],
                }
            )
        for dep in self._artifact_transitive_dependencies(conn, version_id):
            dep_row = self._artifact_row(conn, dep)
            if dep_row is not None and self._artifact_is_retired(dep_row):
                blockers.append(
                    {
                        "version_id": dep,
                        "reason": "reclaimed" if dep_row["reclaimed_at"] else "retired",
                        "indirect": True,
                        "required_by": version_id,
                        "retired_at": dep_row["retired_at"],
                        "reclaimed_at": dep_row["reclaimed_at"],
                    }
                )
        return blockers

    # -- effective versions -------------------------------------------------

    def _artifact_claims_for_resource(
        self, conn: sqlite3.Connection, resource_name: str
    ) -> list[sqlite3.Row]:
        return conn.execute(
            """
            SELECT c.*, o.name AS operation_name, o.forward_status,
                   o.compensation_status, b.status AS batch_status
              FROM artifact_claims c
              JOIN operations o ON o.id = c.operation_id
              JOIN batches b ON b.id = c.batch_id
             WHERE o.resource_name = ?
             ORDER BY c.claimed_at ASC, c.rowid ASC
            """,
            (resource_name,),
        ).fetchall()

    def _effective_version_id(
        self, conn: sqlite3.Connection, resource_name: str
    ) -> Optional[str]:
        """Fold the resource's claim history into its confirmed effective version.

        Only an explicitly successful install changes the version.  A clean
        restoration (compensation/manual restore) puts the original back.  A
        not-executed or still-undecided claim never changes it.  A residual
        acceptance keeps the target installed.
        """

        claims = self._artifact_claims_for_resource(conn, resource_name)
        if not claims:
            return None
        current = claims[0]["original_version_id"]
        for claim in claims:
            if claim["forward_status"] != SUCCEEDED:
                continue
            if claim["compensation_status"] in CLEAN_RESTORATION_STATES:
                current = claim["original_version_id"]
            else:
                current = claim["target_version_id"]
        return current

    def _effective_artifact_row(
        self, conn: sqlite3.Connection, resource_name: str
    ) -> Optional[sqlite3.Row]:
        version_id = self._effective_version_id(conn, resource_name)
        if version_id is None:
            return None
        return self._artifact_row(conn, version_id)

    def _resource_names_known(
        self, conn: sqlite3.Connection
    ) -> list[str]:
        return [
            row["resource_name"]
            for row in conn.execute(
                "SELECT DISTINCT resource_name FROM operations ORDER BY resource_name"
            ).fetchall()
        ]

    # -- protection ---------------------------------------------------------

    def _artifact_protection_map(
        self, conn: sqlite3.Connection
    ) -> dict[str, list[dict[str, Any]]]:
        """Compute every protected version and the concrete reason for it."""

        direct: dict[str, list[dict[str, Any]]] = defaultdict(list)

        def add(version_id: Optional[str], item: dict[str, Any]) -> None:
            if not version_id:
                return
            if item not in direct[version_id]:
                direct[version_id].append(item)

        # 1. The effective version of each resource stays protected even after
        #    its batch ends, until a later operation replaces it.
        for resource_name in self._resource_names_known(conn):
            version_id = self._effective_version_id(conn, resource_name)
            if version_id:
                add(
                    version_id,
                    {
                        "reason": PROTECT_EFFECTIVE,
                        "resource_name": resource_name,
                        "detail": "resource's current effective version",
                    },
                )

        # 2. Live release operations: undecided claims protect target and
        #    original; a success protects the rollback source; a clean restore
        #    leaves only the original.
        claim_rows = conn.execute(
            """
            SELECT c.target_version_id, c.original_version_id,
                   o.name AS operation_name, o.resource_name,
                   o.forward_status, o.compensation_status,
                   b.id AS batch_id, b.status AS batch_status
              FROM artifact_claims c
              JOIN operations o ON o.id = c.operation_id
              JOIN batches b ON b.id = c.batch_id
            """
        ).fetchall()
        for row in claim_rows:
            plan_row = self._plan_for_batch(conn, row["batch_id"])
            plan_open = plan_row is not None and plan_row["status"] not in PLAN_TERMINAL_STATUSES
            if row["batch_status"] in TERMINAL_BATCH_STATUSES and not plan_open:
                # Terminal batches only contribute through the effective-version
                # rule above, so a replaced target stops being protected.
                # A batch whose rollout plan is still open keeps its rollback
                # protection below, even if the member batch itself completed.
                continue
            context = {
                "operation_name": row["operation_name"],
                "batch_id": row["batch_id"],
                "resource_name": row["resource_name"],
            }
            forward = row["forward_status"]
            if forward in {CLAIMED, UNKNOWN}:
                add(
                    row["target_version_id"],
                    {
                        "reason": PROTECT_CLAIM_IN_FLIGHT,
                        "role": "target",
                        **context,
                    },
                )
                add(
                    row["original_version_id"],
                    {
                        "reason": PROTECT_CLAIM_IN_FLIGHT,
                        "role": "original",
                        **context,
                    },
                )
            elif forward == NOT_EXECUTED:
                add(
                    row["original_version_id"],
                    {
                        "reason": PROTECT_ORIGINAL_RETAINED,
                        "role": "original",
                        **context,
                    },
                )
            elif forward == SUCCEEDED:
                if row["compensation_status"] in CLEAN_RESTORATION_STATES:
                    add(
                        row["original_version_id"],
                        {
                            "reason": PROTECT_ORIGINAL_RETAINED,
                            "role": "original_restored",
                            **context,
                        },
                    )
                elif row["compensation_status"] == COMP_RESIDUAL_ACCEPTED:
                    # Acceptance confirms the target is still effective; the
                    # effective-version rule already keeps it protected.
                    continue
                elif row["batch_status"] in TERMINAL_BATCH_STATUSES and not plan_open:
                    # The batch ended successfully: a rollback is no longer
                    # possible, so only the now-effective target is protected.
                    # A passed stage whose plan is still open (later stages
                    # running, or a verdict pending) keeps rollback protection.
                    continue
                else:
                    add(
                        row["original_version_id"],
                        {
                            "reason": PROTECT_ROLLBACK_SOURCE,
                            "role": "original",
                            **context,
                        },
                    )

        # 3. An unclaimed operation in an active batch may still be installed.
        #    It is not protected yet: it has not taken a usage right, and
        #    retirement rejects that later claim.  Reclamation is allowed; the
        #    pending release shows up as a claim blocker on the target version.

        # 4. All protections extend to transitive artifact dependencies.
        reasons: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for version_id, items in direct.items():
            for item in items:
                reasons[version_id].append(dict(item))
        for version_id, items in direct.items():
            for dependency in self._artifact_transitive_dependencies(conn, version_id):
                for item in items:
                    indirect = {
                        "reason": PROTECT_INDIRECT,
                        "role": "dependency",
                        "required_by_version": version_id,
                        "root_reason": item["reason"],
                    }
                    for key in ("operation_name", "batch_id", "resource_name"):
                        if item.get(key) is not None:
                            indirect[key] = item[key]
                    if indirect not in reasons[dependency]:
                        reasons[dependency].append(indirect)
        return dict(reasons)

    def _version_reclaim_protection(
        self, conn: sqlite3.Connection, version_id: str
    ) -> list[dict[str, Any]]:
        return self._artifact_protection_map(conn).get(version_id, [])

    # -- registration -------------------------------------------------------

    def register_artifact(self, spec: ArtifactRegister) -> dict[str, Any]:
        version_id = spec.version_id
        with self.transaction() as conn:
            if self._artifact_row(conn, version_id) is not None:
                raise ApiError(
                    409,
                    "ARTIFACT_ALREADY_REGISTERED",
                    "Version ids are never reusable; this version is already registered.",
                    {"version_id": version_id},
                )
            for dependency in spec.depends_on:
                if dependency == version_id:
                    raise ApiError(
                        422,
                        "SELF_DEPENDENCY",
                        "A version cannot depend on itself.",
                        {"version_id": version_id},
                    )
                dep_row = self._artifact_row(conn, dependency)
                if dep_row is None:
                    raise ApiError(
                        422,
                        "ARTIFACT_DEPENDENCY_NOT_REGISTERED",
                        "A new version may only depend on already registered versions.",
                        {"version_id": version_id, "dependency": dependency},
                    )
                if self._artifact_is_retired(dep_row):
                    raise ApiError(
                        409,
                        "ARTIFACT_DEPENDENCY_RETIRED",
                        "A new version may only depend on versions that are not retired.",
                        {
                            "version_id": version_id,
                            "dependency": dependency,
                            "retired_at": dep_row["retired_at"],
                            "reclaimed_at": dep_row["reclaimed_at"],
                        },
                    )

            ts = self._now_iso()
            conn.execute(
                """
                INSERT INTO artifacts
                  (version_id, name, created_at, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (version_id, spec.name, ts, ts),
            )
            for dependency in spec.depends_on:
                conn.execute(
                    """
                    INSERT INTO artifact_dependencies
                      (version_id, depends_on_version_id, created_at)
                    VALUES (?, ?, ?)
                    """,
                    (version_id, dependency, ts),
                )
            self._event(
                conn,
                None,
                None,
                "artifact_registered",
                {"version_id": version_id, "depends_on": spec.depends_on},
            )
            return self._artifact_detail(conn, version_id)

    def list_artifacts(
        self,
        *,
        retired: Optional[bool] = None,
        reclaimed: Optional[bool] = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            protection = self._artifact_protection_map(conn)
            rows = conn.execute(
                "SELECT * FROM artifacts ORDER BY created_at, rowid LIMIT ?",
                (max(1, min(limit, 2000)),),
            ).fetchall()
            result = []
            for row in rows:
                is_retired = row["retired_at"] is not None
                is_reclaimed = row["reclaimed_at"] is not None
                if retired is not None and is_retired != retired:
                    continue
                if reclaimed is not None and is_reclaimed != reclaimed:
                    continue
                result.append(
                    self._artifact_summary(row, protection.get(row["version_id"], []))
                )
            return result
        finally:
            conn.close()

    def get_artifact(self, version_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            self._require_artifact(conn, version_id)
            return self._artifact_detail(conn, version_id)
        finally:
            conn.close()

    # -- retirement ---------------------------------------------------------

    def retire_artifact(
        self,
        version_id: str,
        req: Optional[ArtifactActionRequest] = None,
    ) -> dict[str, Any]:
        req = req or ArtifactActionRequest()
        with self.transaction() as conn:
            row = self._require_artifact(conn, version_id)
            if row["reclaimed_at"] is not None:
                raise ApiError(
                    409,
                    "ARTIFACT_ALREADY_RECLAIMED",
                    "A reclaimed version is already gone from the simulated store.",
                    {"version_id": version_id, "reclaimed_at": row["reclaimed_at"]},
                )
            already_retired = row["retired_at"] is not None
            if not already_retired:
                ts = self._now_iso()
                conn.execute(
                    """
                    UPDATE artifacts
                       SET retired_at = ?, retired_by = ?, retirement_note = ?,
                           updated_at = ?
                     WHERE version_id = ? AND retired_at IS NULL
                    """,
                    (ts, req.acted_by or "human", req.note, ts, version_id),
                )
                self._event(
                    conn,
                    None,
                    None,
                    "artifact_retired",
                    {"version_id": version_id, "by": req.acted_by, "note": req.note},
                )
            detail = self._artifact_detail(conn, version_id)
            detail["already_retired"] = already_retired
            return detail

    # -- simulated reclamation ---------------------------------------------

    def reclaim_artifact(
        self,
        version_id: str,
        req: Optional[ArtifactActionRequest] = None,
    ) -> dict[str, Any]:
        req = req or ArtifactActionRequest()
        with self.transaction() as conn:
            row = self._require_artifact(conn, version_id)
            if row["reclaimed_at"] is not None:
                # Retrying does not create a second record or change anything.
                detail = self._artifact_detail(conn, version_id)
                detail["already_reclaimed"] = True
                return detail
            if row["retired_at"] is None:
                raise ApiError(
                    409,
                    "ARTIFACT_NOT_RETIRED",
                    "Only a retired version can be reclaimed.",
                    {"version_id": version_id},
                )
            protection = self._version_reclaim_protection(conn, version_id)
            if protection:
                raise ApiError(
                    409,
                    "ARTIFACT_PROTECTED",
                    "The version is still in use and cannot be reclaimed.",
                    {
                        "version_id": version_id,
                        "blockers": protection,
                        "protected_resources": sorted(
                            {
                                item["resource_name"]
                                for item in protection
                                if item.get("resource_name")
                            }
                        ),
                        "protected_releases": sorted(
                            {
                                item["batch_id"]
                                for item in protection
                                if item.get("batch_id")
                            }
                        ),
                    },
                )

            ts = self._now_iso()
            reclamation_id = new_id("recl")
            conn.execute(
                """
                INSERT INTO artifact_reclamations
                  (id, version_id, reclaimed_by, note, reclaimed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (reclamation_id, version_id, req.acted_by or "human", req.note, ts),
            )
            conn.execute(
                """
                UPDATE artifacts
                   SET reclaimed_at = ?, reclaimed_by = ?, reclaim_note = ?,
                       updated_at = ?
                 WHERE version_id = ? AND reclaimed_at IS NULL
                """,
                (ts, req.acted_by or "human", req.note, ts, version_id),
            )
            self._event(
                conn,
                None,
                None,
                "artifact_reclaimed",
                {
                    "version_id": version_id,
                    "reclamation_id": reclamation_id,
                    "by": req.acted_by,
                    "note": req.note,
                    "simulated": True,
                },
            )
            detail = self._artifact_detail(conn, version_id)
            detail["reclamation_id"] = reclamation_id
            detail["already_reclaimed"] = False
            return detail

    def artifact_reclamation_blockers(self, version_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = self._require_artifact(conn, version_id)
            protection = self._version_reclaim_protection(conn, version_id)
            return {
                "version_id": version_id,
                "retired": row["retired_at"] is not None,
                "reclaimed": row["reclaimed_at"] is not None,
                "protected": bool(protection),
                "reclaimable": (
                    row["retired_at"] is not None
                    and row["reclaimed_at"] is None
                    and not protection
                ),
                "blockers": protection,
            }
        finally:
            conn.close()

    # -- serialization ------------------------------------------------------

    def _artifact_summary(
        self, row: sqlite3.Row, protection: list[dict[str, Any]]
    ) -> dict[str, Any]:
        retired = row["retired_at"] is not None
        reclaimed = row["reclaimed_at"] is not None
        return {
            "version_id": row["version_id"],
            "id": row["version_id"],
            "name": row["name"],
            "registered": True,
            "retired": retired,
            "retired_at": row["retired_at"],
            "retired_by": row["retired_by"],
            "retirement_note": row["retirement_note"],
            "reclaimed": reclaimed,
            "reclaimed_at": row["reclaimed_at"],
            "reclaimed_by": row["reclaimed_by"],
            "reclaim_note": row["reclaim_note"],
            "protected": bool(protection),
            "reclaimable": retired and not reclaimed and not protection,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _artifact_detail(
        self, conn: sqlite3.Connection, version_id: str
    ) -> dict[str, Any]:
        row = self._require_artifact(conn, version_id)
        protection = self._version_reclaim_protection(conn, version_id)
        reclamations = [
            _row_to_dict(item)
            for item in conn.execute(
                "SELECT * FROM artifact_reclamations WHERE version_id = ? "
                "ORDER BY reclaimed_at, rowid",
                (version_id,),
            ).fetchall()
        ]
        detail = self._artifact_summary(row, protection)
        detail.update(
            {
                "dependencies": self._artifact_direct_dependencies(conn, version_id),
                "all_dependencies": self._artifact_transitive_dependencies(
                    conn, version_id
                ),
                "dependents": self._artifact_direct_dependents(conn, version_id),
                "installable": not self._artifact_is_retired(row),
                "claim_blockers": self._artifact_claim_blockers(conn, version_id),
                "protection_blockers": protection,
                "reclamations": reclamations,
                "reclamation_records": len(reclamations),
            }
        )
        return detail

    def _batch_artifact_summary(
        self,
        conn: sqlite3.Connection,
        ops: list[dict[str, Any]],
    ) -> dict[str, Any]:
        entries: list[dict[str, Any]] = []
        effective_by_resource: dict[str, Optional[str]] = {}
        for op in ops:
            if not op.get("artifact_version") and not op.get("artifact_claim"):
                continue
            resource = op["resource_name"]
            if resource not in effective_by_resource:
                effective_by_resource[resource] = self._effective_version_id(
                    conn, resource
                )
            target_row = (
                self._artifact_row(conn, op["artifact_version"])
                if op.get("artifact_version")
                else None
            )
            entries.append(
                {
                    "operation_name": op["name"],
                    "operation_id": op["id"],
                    "resource_name": resource,
                    "target_version_id": op.get("artifact_version"),
                    "original_version_id": op.get("artifact_original"),
                    "effective_version_id": effective_by_resource[resource],
                    "target_retired": bool(
                        target_row is not None
                        and self._artifact_is_retired(target_row)
                    ),
                    "target_claim_blockers": self._artifact_claim_blockers(
                        conn, op["artifact_version"]
                    )
                    if op.get("artifact_version")
                    else [],
                    "forward_status": op["forward_status"],
                    "compensation_status": op["compensation_status"],
                }
            )
        protection = self._artifact_protection_map(conn)
        return {
            "operations": entries,
            "effective_by_resource": effective_by_resource,
            "protected_versions": sorted(protection),
        }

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
        plan_stage = self._stage_for_batch(conn, batch_id)
        plan_info: Optional[dict[str, Any]] = None
        if plan_stage is not None:
            plan_row = self._get_plan_row(conn, plan_stage["plan_id"])
            plan_info = {
                "rollout_plan_id": plan_row["id"],
                "plan_status": plan_row["status"],
                "stage_no": plan_stage["stage_no"],
                "stage_status": plan_stage["status"],
                "stage_is_active": plan_stage["status"] == STAGE_ACTIVE,
            }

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
            artifact_claim = conn.execute(
                "SELECT * FROM artifact_claims WHERE operation_id = ? "
                "ORDER BY claimed_at DESC LIMIT 1",
                (op_id,),
            ).fetchone()
            effective_artifact = self._effective_artifact_row(conn, op["resource_name"])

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
            # A plan member batch may claim only while it is the active stage.
            if plan_stage is not None:
                can_claim = can_claim and plan_stage["status"] == STAGE_ACTIVE
            # For a reservation-bound batch, expose whether the booking itself
            # currently permits a new positive claim (now inside its window).
            reservation_open = True
            if batch["oncall_group"]:
                reservation = self._latest_reservation_row(conn, batch["id"])
                reservation_open = bool(
                    reservation
                    and reservation["status"] in RESERVATION_BLOCKING_STATES
                    and reservation["start_at"] <= self._now_minute() < reservation["end_at"]
                )
                can_claim = can_claim and reservation_open
            comp_blockers = self._compensation_claim_blockers(conn, op)
            # Some blockers describe current state rather than DAG; expose both.
            comp_eligible = not comp_blockers and batch["status"] == ROLLING_BACK

            artifact_blockers = (
                self._artifact_claim_blockers(conn, op["artifact_version"])
                if op["artifact_version"]
                else []
            )
            if artifact_blockers:
                # A retired target (or transitive dependency) removes the
                # version from new installs without affecting reporting.
                can_claim = False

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
                    "claim_blockers": artifact_blockers,
                    "artifact_claim_blockers": artifact_blockers,
                    "reservation_open": reservation_open,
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
                    "artifact_version": op["artifact_version"],
                    "artifact_target": op["artifact_version"],
                    "artifact_original": artifact_claim["original_version_id"]
                    if artifact_claim is not None
                    else None,
                    "artifact_claim": _row_to_dict(artifact_claim),
                    "effective_artifact": _row_to_dict(effective_artifact),
                    "effective_artifact_version": effective_artifact["version_id"]
                    if effective_artifact is not None
                    else None,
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
            "can_complete": batch["status"] == ACTIVE and all_forward_succeeded and plan_stage is None,
            "completable": batch["status"] == ACTIVE and all_forward_succeeded and plan_stage is None,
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
            "oncall_group": batch["oncall_group"],
            "reservation_required": bool(batch["oncall_group"]),
            "reservation": self._batch_reservation_summary(conn, batch["id"]),
            "run_slot": self._run_slot(conn, batch["id"]),
            "rollout_plan": plan_info,
            "terminate_reason": batch["terminate_reason"],
            "requested_by": batch["requested_by"],
            "created_at": batch["created_at"],
            "updated_at": batch["updated_at"],
            "completed_at": batch["completed_at"],
            "released_at": batch["released_at"],
            "operations": ops,
            "resources": resources,
            "artifacts": self._batch_artifact_summary(conn, ops),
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

    def _batch_reservation_summary(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[dict[str, Any]]:
        row = self._latest_reservation_row(conn, batch_id)
        if row is None:
            return None
        detail = self._reservation_detail(conn, row)
        return {
            "id": detail["id"],
            "status": detail["status"],
            "state": detail["state"],
            "version": detail["version"],
            "booked_start": detail["booked_start"],
            "booked_end": detail["booked_end"],
            "duration_minutes": detail["duration_minutes"],
            "resources": detail["resources"],
            "run_slot": detail["run_slot"],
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
        batch_id: Optional[str],
        operation_id: Optional[str],
        event_type: str,
        payload: dict[str, Any],
        plan_id: Optional[str] = None,
    ) -> None:
        conn.execute(
            "INSERT INTO events (batch_id, operation_id, plan_id, event_type, payload, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                batch_id,
                operation_id,
                plan_id,
                event_type,
                json.dumps(payload, ensure_ascii=False),
                self._now_iso(),
            ),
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




# Staged rollout plans live in a dedicated module.  Importing it after the core
# class is defined avoids a circular-import problem; the subclass below is the
# concrete service used everywhere (including ``create_app``).
from .rollout import RolloutPlanMixin  # noqa: E402


class _ConcreteReleaseService(ReleaseService, RolloutPlanMixin):
    pass


ReleaseService = _ConcreteReleaseService  # type: ignore[assignment,misc]
