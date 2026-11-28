"""Staged rollout plans built on top of release batches.

A rollout plan orders a set of existing *unclaimed, unfinished* batches into
stages (one batch per stage, pairwise disjoint resources).  Starting a plan is
atomic: it validates every constraint, binds all member batches exclusively to
the plan, and reserves every plan resource (via ``resource_locks`` rows in
``PLAN_RESERVED`` state that share the same partial unique index as real
``HELD`` locks).  A failed start therefore leaves no partial binding.

While a plan is open:

* only the current stage's batch may take new forward claims, still subject to
  that batch's own DAG/artifact/reservation rules;
* resources of later/passed stages stay reserved, so no batch outside the plan
  can claim any of them;
* a health PASS opens the next stage; the last PASS closes the plan as
  SUCCEEDED; a health FAIL, an explicit ``NOT_EXECUTED`` forward report or an
  operator termination starts a whole-plan rollback;
* rollback disposes claimed stages back-to-front; the member batches keep using
  their original compensation / manual-restore / residual-acceptance rules.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Optional

from .models import RolloutHealthRequest, RolloutPlanCreate, RolloutTerminateRequest
from .service import (
    ACTIVE,
    LOCK_PLAN_RESERVED,
    NOT_EXECUTED,
    PLAN_ACTIVE,
    PLAN_CLOSED_CLEAN,
    PLAN_CLOSED_RESIDUAL,
    PLAN_ROLLING_BACK,
    PLAN_SUCCEEDED,
    ROLLING_BACK,
    STAGE_ACTIVE,
    STAGE_AWAITING_HEALTH,
    STAGE_DISPOSED_CLEAN,
    STAGE_DISPOSED_RESIDUAL,
    STAGE_FAILED,
    STAGE_PASSED,
    STAGE_PENDING,
    STAGE_ROLLING_BACK,
    STAGE_SKIPPED,
    SUCCEEDED,
    TERMINAL_BATCH_STATUSES,
    ApiError,
    new_id,
)


# Stage states that describe a fully disposed member batch.
STAGE_DISPOSED_STATES = {STAGE_DISPOSED_CLEAN, STAGE_DISPOSED_RESIDUAL}


class RolloutPlanMixin:
    """Rollout-plan behaviour mixed into :class:`~app.service.ReleaseService`."""

    # ------------------------------------------------------------------
    # Lookups
    # ------------------------------------------------------------------

    def _get_plan_row(self, conn: sqlite3.Connection, plan_ref: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM rollout_plans WHERE id = ?", (plan_ref,)
        ).fetchone()
        if row is None:
            raise ApiError(
                404, "ROLLOUT_PLAN_NOT_FOUND", f"Rollout plan {plan_ref!r} not found."
            )
        return row

    def _plan_stage_rows(
        self, conn: sqlite3.Connection, plan_id: str
    ) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM rollout_stages WHERE plan_id = ? ORDER BY stage_no",
            (plan_id,),
        ).fetchall()

    def _stage_for_batch(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM rollout_stages WHERE batch_id = ?", (batch_id,)
        ).fetchone()

    def _plan_for_batch(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> Optional[sqlite3.Row]:
        stage = self._stage_for_batch(conn, batch_id)
        if stage is None:
            return None
        return conn.execute(
            "SELECT * FROM rollout_plans WHERE id = ?", (stage["plan_id"],)
        ).fetchone()

    # ------------------------------------------------------------------
    # Plan creation / atomic start
    # ------------------------------------------------------------------

    def create_rollout_plan(self, spec: RolloutPlanCreate) -> dict[str, Any]:
        plan_id = (spec.id or new_id("plan")).strip()
        if "/" in plan_id or len(plan_id) > 128:
            raise ApiError(
                422, "INVALID_ROLLOUT_PLAN_ID", "Plan id must be a short path-safe value."
            )

        # Structural validation happens before opening the write transaction;
        # every database-backed check below runs inside the single transaction
        # so a failed start never leaves partial bindings or reservations.
        stage_batch_ids: list[str] = []
        seen_batches: set[str] = set()
        for stage in spec.stages:
            if stage.batch_id in seen_batches:
                raise ApiError(
                    422,
                    "DUPLICATE_STAGE_BATCH",
                    "Each batch may appear at most once in a rollout plan.",
                    {"batch_id": stage.batch_id},
                )
            seen_batches.add(stage.batch_id)
            stage_batch_ids.append(stage.batch_id)

        with self.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM rollout_plans WHERE id = ?", (plan_id,)
            ).fetchone():
                raise ApiError(
                    409, "ROLLOUT_PLAN_EXISTS", f"Rollout plan {plan_id!r} already exists."
                )

            ts = self._now_iso()
            all_resources: list[tuple[str, int, str, str]] = []
            seen_resources: set[str] = set()
            stage_records: list[dict[str, Any]] = []

            for stage_no, batch_id in enumerate(stage_batch_ids, start=1):
                batch = conn.execute(
                    "SELECT * FROM batches WHERE id = ?", (batch_id,)
                ).fetchone()
                if batch is None:
                    raise ApiError(
                        404,
                        "BATCH_NOT_FOUND",
                        f"Stage {stage_no} references unknown batch {batch_id!r}.",
                        {"stage_no": stage_no, "batch_id": batch_id},
                    )
                if batch["status"] in TERMINAL_BATCH_STATUSES:
                    raise ApiError(
                        409,
                        "BATCH_ALREADY_ENDED",
                        "Only unfinished batches can join a rollout plan.",
                        {"stage_no": stage_no, "batch_id": batch_id,
                         "batch_status": batch["status"]},
                    )
                # "尚未领取": no forward attempt may exist yet.
                claimed = conn.execute(
                    "SELECT 1 FROM operation_attempts WHERE batch_id = ? LIMIT 1",
                    (batch_id,),
                ).fetchone()
                if claimed is not None:
                    raise ApiError(
                        409,
                        "BATCH_ALREADY_CLAIMED",
                        "A plan stage batch must not have any claimed operation yet.",
                        {"stage_no": stage_no, "batch_id": batch_id},
                    )
                other_plan = conn.execute(
                    "SELECT plan_id FROM rollout_stages WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                if other_plan is not None:
                    raise ApiError(
                        409,
                        "BATCH_BOUND_TO_ANOTHER_PLAN",
                        "The batch is already bound to a rollout plan.",
                        {"stage_no": stage_no, "batch_id": batch_id,
                         "rollout_plan_id": other_plan["plan_id"]},
                    )

                ops = conn.execute(
                    "SELECT id, name, resource_name FROM operations "
                    "WHERE batch_id = ? ORDER BY position",
                    (batch_id,),
                ).fetchall()
                if not ops:
                    raise ApiError(
                        422,
                        "BATCH_HAS_NO_OPERATIONS",
                        "A plan stage batch must contain operations.",
                        {"stage_no": stage_no, "batch_id": batch_id},
                    )
                for op in ops:
                    resource = op["resource_name"]
                    if resource in seen_resources:
                        raise ApiError(
                            409,
                            "PLAN_RESOURCE_OVERLAP",
                            "Plan stages must use pairwise disjoint resources.",
                            {"stage_no": stage_no, "batch_id": batch_id,
                             "resource_name": resource},
                        )
                    # All plan resources must be free of any other (unfinished)
                    # batch occupancy, including reservations of other plans.
                    lock = conn.execute(
                        "SELECT * FROM resource_locks "
                        "WHERE resource_name = ? AND released_at IS NULL",
                        (resource,),
                    ).fetchone()
                    if lock is not None:
                        raise ApiError(
                            409,
                            "RESOURCE_OCCUPIED",
                            "A plan resource is already occupied by another batch or plan.",
                            {"stage_no": stage_no, "batch_id": batch_id,
                             "resource_name": resource,
                             "other_batch_id": lock["batch_id"],
                             "lock_status": lock["status"]},
                        )
                    seen_resources.add(resource)
                    all_resources.append((resource, stage_no, batch_id, op["id"]))

                stage_records.append(
                    {"stage_no": stage_no, "batch_id": batch_id}
                )

            # All checks passed: persist the plan, stages and every resource
            # reservation atomically.  The resource_locks partial unique index
            # is the last line of defence against a racing claim/plan.
            conn.execute(
                """
                INSERT INTO rollout_plans
                  (id, name, status, created_by, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (plan_id, spec.name, PLAN_ACTIVE, spec.created_by, ts, ts),
            )
            for record in stage_records:
                conn.execute(
                    """
                    INSERT INTO rollout_stages
                      (id, plan_id, stage_no, batch_id, status, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_id("stage"),
                        plan_id,
                        record["stage_no"],
                        record["batch_id"],
                        STAGE_ACTIVE if record["stage_no"] == 1 else STAGE_PENDING,
                        ts,
                        ts,
                    ),
                )
                # A plan member batch must never self-complete (e.g. an
                # auto_complete batch driven by the simulator); the plan's
                # health flow alone decides when a stage advances or closes.
                conn.execute(
                    "UPDATE batches SET auto_complete = 0, updated_at = ? WHERE id = ?",
                    (ts, record["batch_id"]),
                )
            for resource, stage_no, batch_id, op_id in all_resources:
                conn.execute(
                    """
                    INSERT INTO rollout_plan_resources
                      (plan_id, resource_name, stage_no, batch_id, operation_id)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (plan_id, resource, stage_no, batch_id, op_id),
                )
                try:
                    conn.execute(
                        "INSERT INTO resource_locks "
                        "(resource_name, batch_id, operation_id, status, acquired_at) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (resource, batch_id, op_id, LOCK_PLAN_RESERVED, ts),
                    )
                except sqlite3.IntegrityError as exc:
                    raise ApiError(
                        409,
                        "RESOURCE_OCCUPIED",
                        "A plan resource became occupied concurrently; start aborted.",
                        {"resource_name": resource},
                    ) from exc

            self._event(
                conn, None, None, "rollout_plan_started",
                {
                    "rollout_plan_id": plan_id,
                    "stages": [
                        {"stage_no": r["stage_no"], "batch_id": r["batch_id"]}
                        for r in stage_records
                    ],
                    "resources": sorted(seen_resources),
                    "created_by": spec.created_by,
                },
                plan_id=plan_id,
            )
            return self._rollout_plan_detail(conn, plan_id)

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def list_rollout_plans(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT id FROM rollout_plans ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (max(1, min(limit, 500)),),
            ).fetchall()
            return [self._rollout_plan_detail(conn, row["id"]) for row in rows]
        finally:
            conn.close()

    def get_rollout_plan(self, plan_ref: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            plan = self._get_plan_row(conn, plan_ref)
            return self._rollout_plan_detail(conn, plan["id"])
        finally:
            conn.close()

    def list_rollout_plan_events(self, plan_ref: str, limit: int = 500) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            self._get_plan_row(conn, plan_ref)
            rows = conn.execute(
                "SELECT * FROM events WHERE plan_id = ? ORDER BY id ASC LIMIT ?",
                (plan_ref, max(1, min(limit, 2000))),
            ).fetchall()
            return [self._event_row(row) for row in rows]
        finally:
            conn.close()

    @staticmethod
    def _event_row(row: sqlite3.Row) -> dict[str, Any]:
        import json as _json

        item = dict(row)
        try:
            item["payload"] = _json.loads(item.get("payload") or "{}")
        except _json.JSONDecodeError:
            pass
        return item

    # ------------------------------------------------------------------
    # Health conclusions
    # ------------------------------------------------------------------

    def record_stage_health(
        self, plan_ref: str, req: RolloutHealthRequest
    ) -> dict[str, Any]:
        with self.transaction() as conn:
            ts = self._now_iso()
            plan = self._get_plan_row(conn, plan_ref)
            if plan["status"] != PLAN_ACTIVE:
                raise ApiError(
                    409,
                    "ROLLOUT_PLAN_NOT_ACTIVE",
                    "Health conclusions are accepted only while the plan is active.",
                    {"rollout_plan_id": plan["id"], "plan_status": plan["status"]},
                )
            stages = self._plan_stage_rows(conn, plan["id"])
            waiting = next(
                (s for s in stages if s["status"] == STAGE_AWAITING_HEALTH), None
            )
            if waiting is None:
                raise ApiError(
                    409,
                    "NO_STAGE_AWAITING_HEALTH",
                    "No stage is currently waiting for a health conclusion.",
                    {"rollout_plan_id": plan["id"]},
                )

            # A recorded verdict is immutable; a repeated or late conclusion is
            # idempotent when identical and otherwise rejected.
            if waiting["health_verdict"] is not None:
                if waiting["health_verdict"] == req.verdict:
                    return self._rollout_plan_detail(conn, plan["id"])
                raise ApiError(
                    409,
                    "STAGE_HEALTH_ALREADY_DECIDED",
                    "The stage already has a different health conclusion.",
                    {"stage_no": waiting["stage_no"],
                     "current": waiting["health_verdict"],
                     "received": req.verdict},
                )

            conn.execute(
                """
                UPDATE rollout_stages
                   SET health_verdict = ?, health_reason = ?, health_decided_by = ?,
                       health_decided_at = ?, updated_at = ?
                 WHERE id = ?
                """,
                (
                    req.verdict,
                    req.reason,
                    req.decided_by,
                    ts,
                    ts,
                    waiting["id"],
                ),
            )
            self._event(
                conn,
                waiting["batch_id"],
                None,
                "stage_health_decided",
                {
                    "rollout_plan_id": plan["id"],
                    "stage_no": waiting["stage_no"],
                    "batch_id": waiting["batch_id"],
                    "verdict": req.verdict,
                    "reason": req.reason,
                    "decided_by": req.decided_by,
                },
                plan_id=plan["id"],
            )

            if req.verdict == "FAIL":
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_FAILED, ts, waiting["id"]),
                )
                self._begin_plan_rollback(
                    conn,
                    plan["id"],
                    reason="stage_health_failed",
                    requested_by=req.decided_by,
                    ts=ts,
                )
            else:
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_PASSED, ts, waiting["id"]),
                )
                next_stage = next(
                    (s for s in stages if s["stage_no"] == waiting["stage_no"] + 1),
                    None,
                )
                if next_stage is None:
                    # Last stage passed: the plan succeeds.  Every member
                    # batch is fully successful; close them and release their
                    # real HELD locks (run slots/reservations were already
                    # released when each stage entered AWAITING_HEALTH).
                    for stage_row in stages:
                        member = self._get_batch_row(conn, stage_row["batch_id"])
                        if member["status"] not in TERMINAL_BATCH_STATUSES:
                            self._complete_batch(conn, member["id"], ts)
                    conn.execute(
                        "UPDATE rollout_plans SET status = ?, closed_at = ?, updated_at = ? WHERE id = ?",
                        (PLAN_SUCCEEDED, ts, ts, plan["id"]),
                    )
                    self._release_plan_reservations(conn, plan["id"], ts)
                    self._event(
                        conn, None, None, "rollout_plan_succeeded",
                        {"rollout_plan_id": plan["id"]},
                        plan_id=plan["id"],
                    )
                else:
                    conn.execute(
                        "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                        (STAGE_ACTIVE, ts, next_stage["id"]),
                    )
                    self._event(
                        conn,
                        next_stage["batch_id"],
                        None,
                        "stage_activated",
                        {
                            "rollout_plan_id": plan["id"],
                            "stage_no": next_stage["stage_no"],
                            "batch_id": next_stage["batch_id"],
                        },
                        plan_id=plan["id"],
                    )
            return self._rollout_plan_detail(conn, plan["id"])

    # ------------------------------------------------------------------
    # Operator termination
    # ------------------------------------------------------------------

    def terminate_rollout_plan(
        self, plan_ref: str, req: Optional[RolloutTerminateRequest] = None
    ) -> dict[str, Any]:
        req = req or RolloutTerminateRequest()
        with self.transaction() as conn:
            ts = self._now_iso()
            plan = self._get_plan_row(conn, plan_ref)
            if plan["status"] in (PLAN_SUCCEEDED, PLAN_CLOSED_CLEAN, PLAN_CLOSED_RESIDUAL):
                raise ApiError(
                    409,
                    "ROLLOUT_PLAN_ALREADY_CLOSED",
                    "A closed rollout plan cannot be terminated.",
                    {"rollout_plan_id": plan["id"], "plan_status": plan["status"]},
                )
            if plan["status"] == PLAN_ROLLING_BACK:
                # Termination is idempotent once rollback is underway.
                return self._rollout_plan_detail(conn, plan["id"])
            self._begin_plan_rollback(
                conn,
                plan["id"],
                reason=req.reason or "plan_termination_requested",
                requested_by=req.requested_by,
                ts=ts,
            )
            conn.execute(
                "UPDATE rollout_plans SET requested_by = COALESCE(?, requested_by), "
                "terminate_reason = COALESCE(?, terminate_reason), updated_at = ? WHERE id = ?",
                (req.requested_by, req.reason, ts, plan["id"]),
            )
            self._event(
                conn, None, None, "rollout_plan_termination_requested",
                {"rollout_plan_id": plan["id"], "reason": req.reason,
                 "requested_by": req.requested_by},
                plan_id=plan["id"],
            )
            return self._rollout_plan_detail(conn, plan["id"])

    # ------------------------------------------------------------------
    # Whole-plan rollback
    # ------------------------------------------------------------------

    def _begin_plan_rollback(
        self,
        conn: sqlite3.Connection,
        plan_id: str,
        *,
        reason: str,
        requested_by: Optional[str],
        ts: str,
    ) -> None:
        """Flip plan and every not-yet-disposed member batch into rollback.

        Forward claims are closed everywhere; pending (never reached or
        unclaimed) stages become SKIPPED with their operations marked
        NOT_EXECUTED.  Claimed stages enter ROLLING_BACK and keep accepting
        in-flight forward reports.
        """

        plan = self._get_plan_row(conn, plan_id)
        if plan["status"] != PLAN_ACTIVE:
            return
        conn.execute(
            "UPDATE rollout_plans SET status = ?, terminate_reason = ?, "
            "requested_by = COALESCE(?, requested_by), updated_at = ? WHERE id = ?",
            (PLAN_ROLLING_BACK, reason, requested_by, ts, plan_id),
        )
        stages = self._plan_stage_rows(conn, plan_id)
        for stage in stages:
            if stage["status"] in STAGE_DISPOSED_STATES:
                continue
            batch = self._get_batch_row(conn, stage["batch_id"])
            if batch["status"] in TERMINAL_BATCH_STATUSES:
                # A passed stage's COMPLETED batch must be reopened so its
                # successful operations can be compensated/restored.  Its
                # locks were released at completion; re-acquire them so the
                # resources stay protected for the back-to-front rollback.
                conn.execute(
                    "UPDATE batches SET status = ?, updated_at = ? WHERE id = ?",
                    (ROLLING_BACK, ts, batch["id"]),
                )
                plan_ops = conn.execute(
                    "SELECT operation_id, resource_name FROM rollout_plan_resources "
                    "WHERE plan_id = ? AND batch_id = ?",
                    (plan_id, batch["id"]),
                ).fetchall()
                for plan_op in plan_ops:
                    try:
                        conn.execute(
                            "UPDATE resource_locks SET released_at = NULL, status = 'HELD', "
                            "acquired_at = ? WHERE resource_name = ? AND operation_id = ?",
                            (ts, plan_op["resource_name"], plan_op["operation_id"]),
                        )
                    except sqlite3.IntegrityError as exc:
                        raise ApiError(
                            409,
                            "RESOURCE_OCCUPIED",
                            "A resource needed for plan rollback became occupied.",
                            {"resource_name": plan_op["resource_name"]},
                        ) from exc
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_ROLLING_BACK, ts, stage["id"]),
                )
                self._event(
                    conn, batch["id"], None, "plan_stage_reopened_for_rollback",
                    {"rollout_plan_id": plan_id, "stage_no": stage["stage_no"]},
                    plan_id=plan_id,
                )
                continue

            # Mark never-claimed operations as NOT_EXECUTED (same rule as a
            # normal batch rollback) and move the batch itself into rollback.
            self._begin_rollback(
                conn,
                batch["id"],
                reason=f"rollout_plan:{reason}",
                requested_by=requested_by,
                ts=ts,
            )
            pending_ops = conn.execute(
                "SELECT COUNT(*) AS n FROM operations "
                "WHERE batch_id = ? AND forward_status != ?",
                (batch["id"], NOT_EXECUTED),
            ).fetchone()["n"]
            if pending_ops == 0:
                # Nothing was ever done in this stage: it is skipped and its
                # member batch will close as part of the reconciliation order.
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_SKIPPED, ts, stage["id"]),
                )
            else:
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_ROLLING_BACK, ts, stage["id"]),
                )
        self._event(
            conn, None, None, "rollout_plan_rollback_started",
            {"rollout_plan_id": plan_id, "reason": reason},
            plan_id=plan_id,
        )

    def _reconcile_rollout_plan(
        self, conn: sqlite3.Connection, plan_id: str, ts: str
    ) -> None:
        """Drive plan-level transitions after any member-batch write.

        Active side: once the current stage's batch is fully successful, move
        the stage to AWAITING_HEALTH and release its run slot / reservation
        (resources and restoration artifacts stay protected).

        Rollback side: stages must be disposed back-to-front; a later stage is
        only considered after the previous later one is fully settled.  The
        plan closes once every stage is disposed, distinguishing full
        restoration from accepted residual.
        """

        plan = self._get_plan_row(conn, plan_id)
        stages = self._plan_stage_rows(conn, plan_id)

        if plan["status"] == PLAN_ACTIVE:
            current = next(
                (s for s in stages if s["status"] == STAGE_ACTIVE), None
            )
            if current is None:
                return
            batch = self._get_batch_row(conn, current["batch_id"])
            all_succeeded = conn.execute(
                "SELECT COUNT(*) AS n FROM operations "
                "WHERE batch_id = ? AND forward_status != ?",
                (batch["id"], SUCCEEDED),
            ).fetchone()["n"] == 0
            has_ops = conn.execute(
                "SELECT COUNT(*) AS n FROM operations WHERE batch_id = ?",
                (batch["id"],),
            ).fetchone()["n"] > 0
            if all_succeeded and has_ops and batch["status"] == ACTIVE:
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_AWAITING_HEALTH, ts, current["id"]),
                )
                # The stage no longer occupies an on-call run slot or the
                # reservation calendar while waiting for the health verdict.
                self._release_run_slot(
                    conn, batch["id"], ts, "stage_awaiting_health"
                )
                self._close_active_reservation(
                    conn, batch["id"], ts, "stage_awaiting_health"
                )
                self._event(
                    conn, batch["id"], None, "stage_awaiting_health",
                    {"rollout_plan_id": plan_id, "stage_no": current["stage_no"],
                     "batch_id": batch["id"]},
                    plan_id=plan_id,
                )
            return

        if plan["status"] != PLAN_ROLLING_BACK:
            return

        # Back-to-front disposal.  A stage may close only when every later
        # stage is already disposed (or skipped without any action).
        for stage in reversed(stages):
            if stage["status"] in STAGE_DISPOSED_STATES:
                continue
            batch = self._get_batch_row(conn, stage["batch_id"])
            ops = conn.execute(
                "SELECT * FROM operations WHERE batch_id = ?", (batch["id"],)
            ).fetchall()
            settled = all(self._operation_settled(op) for op in ops)
            if not settled:
                # A later stage is still being handled; earlier stages wait.
                return
            has_residual = any(
                op["compensation_status"] == "RESIDUAL_ACCEPTED" for op in ops
            )
            if stage["status"] == STAGE_SKIPPED:
                new_status = STAGE_DISPOSED_CLEAN
            else:
                new_status = (
                    STAGE_DISPOSED_RESIDUAL if has_residual else STAGE_DISPOSED_CLEAN
                )
            conn.execute(
                "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                (new_status, ts, stage["id"]),
            )
            # Close the member batch using the normal machinery so locks of
            # already-settled operations are released in the defined order.
            if batch["status"] not in TERMINAL_BATCH_STATUSES:
                self._close_rollback(conn, batch["id"], has_residual, ts)
            self._event(
                conn, batch["id"], None, "plan_stage_disposed",
                {"rollout_plan_id": plan_id, "stage_no": stage["stage_no"],
                 "batch_id": batch["id"], "disposition": new_status},
                plan_id=plan_id,
            )

        # Re-read stages: the back-to-front loop disposes every stage that is
        # settled in the required order within a single reconciliation pass.
        final_stages = self._plan_stage_rows(conn, plan_id)
        if not all(s["status"] in STAGE_DISPOSED_STATES for s in final_stages):
            return

        # Every stage is disposed: close the plan.
        any_residual = any(
            s["status"] == STAGE_DISPOSED_RESIDUAL for s in final_stages
        )
        plan_status = PLAN_CLOSED_RESIDUAL if any_residual else PLAN_CLOSED_CLEAN
        closure_kind = "RESIDUAL" if any_residual else "CLEAN"
        conn.execute(
            "UPDATE rollout_plans SET status = ?, closure_kind = ?, closed_at = ?, "
            "updated_at = ? WHERE id = ?",
            (plan_status, closure_kind, ts, ts, plan_id),
        )
        self._release_plan_reservations(conn, plan_id, ts)
        self._event(
            conn, None, None, "rollout_plan_closed",
            {"rollout_plan_id": plan_id, "closure_kind": closure_kind},
            plan_id=plan_id,
        )

    def _release_plan_reservations(
        self, conn: sqlite3.Connection, plan_id: str, ts: str
    ) -> None:
        """Release every still-reserved resource lock owned by the plan."""

        rows = conn.execute(
            """
            SELECT l.resource_name, l.batch_id, l.operation_id
              FROM resource_locks l
              JOIN rollout_plan_resources p
                ON p.plan_id = ? AND p.resource_name = l.resource_name
             WHERE l.released_at IS NULL AND l.status = ?
            """,
            (plan_id, LOCK_PLAN_RESERVED),
        ).fetchall()
        for row in rows:
            conn.execute(
                "UPDATE resource_locks SET released_at = ? "
                "WHERE resource_name = ? AND released_at IS NULL AND status = ?",
                (ts, row["resource_name"], LOCK_PLAN_RESERVED),
            )

    # ------------------------------------------------------------------
    # Hooks invoked by the batch state machine
    # ------------------------------------------------------------------

    def _plan_forward_claim_gate(
        self, conn: sqlite3.Connection, batch: sqlite3.Row
    ) -> Optional[sqlite3.Row]:
        """Validate plan membership for a new forward claim.

        Returns the member-batch's stage row when the batch belongs to a plan,
        after enforcing that only the current active stage may claim.  Returns
        ``None`` for batches that are not part of any plan.
        """

        stage = self._stage_for_batch(conn, batch["id"])
        if stage is None:
            return None
        plan = self._get_plan_row(conn, stage["plan_id"])
        if plan["status"] != PLAN_ACTIVE:
            raise ApiError(
                409,
                "ROLLOUT_PLAN_FORWARD_CLOSED",
                "The rollout plan is rolling back or closed; no new forward claim is allowed.",
                {"rollout_plan_id": plan["id"], "plan_status": plan["status"],
                 "stage_no": stage["stage_no"], "stage_status": stage["status"]},
            )
        if stage["status"] != STAGE_ACTIVE:
            raise ApiError(
                409,
                "STAGE_NOT_ACTIVE",
                "Only the current active stage may take new forward claims.",
                {"rollout_plan_id": plan["id"], "stage_no": stage["stage_no"],
                 "stage_status": stage["status"]},
            )
        return stage

    def _plan_guard_batch_action(
        self, conn: sqlite3.Connection, batch_id: str, action: str
    ) -> None:
        """Block direct batch endpoints that must be driven by the plan."""

        stage = self._stage_for_batch(conn, batch_id)
        if stage is None:
            return
        plan = self._get_plan_row(conn, stage["plan_id"])
        raise ApiError(
            409,
            "BATCH_GOVERNED_BY_ROLLOUT_PLAN",
            "Member batches cannot be completed, terminated or rolled back "
            "directly; drive the rollout plan instead.",
            {"batch_id": batch_id, "rollout_plan_id": plan["id"],
             "stage_no": stage["stage_no"], "stage_status": stage["status"],
             "plan_status": plan["status"], "blocked_action": action},
        )

    def _plan_rollback_gate(
        self, conn: sqlite3.Connection, batch_id: str
    ) -> None:
        """Enforce back-to-front disposal during a whole-plan rollback.

        A member batch may only be *newly* handled (compensation claim,
        manual restore, residual acceptance) once every later stage that
        actually performed work is already fully disposed.  A skipped stage
        (nothing was ever claimed) is disposed automatically.
        """

        stage = self._stage_for_batch(conn, batch_id)
        if stage is None:
            return
        plan = self._get_plan_row(conn, stage["plan_id"])
        if plan["status"] != PLAN_ROLLING_BACK:
            return
        if stage["status"] in STAGE_DISPOSED_STATES:
            return
        # A skipped stage never performed work; its operations were all marked
        # NOT_EXECUTED when rollback began, so it can be disposed immediately
        # and must not block the real back-to-front disposal order.
        for later in conn.execute(
            "SELECT * FROM rollout_stages WHERE plan_id = ? AND stage_no > ? "
            "AND status = ? ORDER BY stage_no",
            (plan["id"], stage["stage_no"], STAGE_SKIPPED),
        ).fetchall():
            member = self._get_batch_row(conn, later["batch_id"])
            ops = conn.execute(
                "SELECT * FROM operations WHERE batch_id = ?", (member["id"],)
            ).fetchall()
            if ops and all(self._operation_settled(op) for op in ops):
                ts = self._now_iso()
                conn.execute(
                    "UPDATE rollout_stages SET status = ?, updated_at = ? WHERE id = ?",
                    (STAGE_DISPOSED_CLEAN, ts, later["id"]),
                )
                if member["status"] not in TERMINAL_BATCH_STATUSES:
                    self._close_rollback(conn, member["id"], False, ts)
                self._event(
                    conn, member["id"], None, "plan_stage_disposed",
                    {"rollout_plan_id": plan["id"], "stage_no": later["stage_no"],
                     "batch_id": member["id"], "disposition": STAGE_DISPOSED_CLEAN},
                    plan_id=plan["id"],
                )
        later = conn.execute(
            "SELECT stage_no, batch_id, status FROM rollout_stages "
            "WHERE plan_id = ? AND stage_no > ? ORDER BY stage_no",
            (plan["id"], stage["stage_no"]),
        ).fetchall()
        blocking = [
            {"stage_no": row["stage_no"], "batch_id": row["batch_id"],
             "stage_status": row["status"]}
            for row in later
            if row["status"] not in STAGE_DISPOSED_STATES
        ]
        if blocking:
            raise ApiError(
                409,
                "ROLLOUT_STAGE_ORDER",
                "Later stages must be fully disposed before handling this stage.",
                {"rollout_plan_id": plan["id"], "stage_no": stage["stage_no"],
                 "blocking_later_stages": blocking},
            )

    # ------------------------------------------------------------------
    # Serialization
    # ------------------------------------------------------------------

    def _rollout_plan_detail(
        self, conn: sqlite3.Connection, plan_id: str
    ) -> dict[str, Any]:
        plan = self._get_plan_row(conn, plan_id)
        stages = self._plan_stage_rows(conn, plan_id)
        stage_payload: list[dict[str, Any]] = []
        current_stage_no: Optional[int] = None
        waiting_stage_no: Optional[int] = None
        for stage in stages:
            if stage["status"] == STAGE_ACTIVE:
                current_stage_no = stage["stage_no"]
            if stage["status"] == STAGE_AWAITING_HEALTH:
                waiting_stage_no = stage["stage_no"]
            batch = self._get_batch_row(conn, stage["batch_id"])
            resources = [
                row["resource_name"]
                for row in conn.execute(
                    "SELECT resource_name FROM rollout_plan_resources "
                    "WHERE plan_id = ? AND batch_id = ? ORDER BY resource_name",
                    (plan_id, stage["batch_id"]),
                ).fetchall()
            ]
            stage_payload.append(
                {
                    "stage_no": stage["stage_no"],
                    "id": stage["id"],
                    "batch_id": stage["batch_id"],
                    "batch_status": batch["status"],
                    "status": stage["status"],
                    "state": stage["status"],
                    "health_verdict": stage["health_verdict"],
                    "health_reason": stage["health_reason"],
                    "health_decided_by": stage["health_decided_by"],
                    "health_decided_at": stage["health_decided_at"],
                    "awaiting_health": stage["status"] == STAGE_AWAITING_HEALTH,
                    "disposed": stage["status"] in STAGE_DISPOSED_STATES,
                    "resources": resources,
                    "updated_at": stage["updated_at"],
                }
            )

        reserved_resources = [
            row["resource_name"]
            for row in conn.execute(
                "SELECT resource_name FROM resource_locks "
                "WHERE status = ? AND released_at IS NULL "
                "AND resource_name IN "
                "(SELECT resource_name FROM rollout_plan_resources WHERE plan_id = ?) "
                "ORDER BY resource_name",
                (LOCK_PLAN_RESERVED, plan_id),
            ).fetchall()
        ]
        return {
            "id": plan["id"],
            "rollout_plan_id": plan["id"],
            "name": plan["name"],
            "status": plan["status"],
            "state": plan["status"],
            "closure_kind": plan["closure_kind"],
            "terminate_reason": plan["terminate_reason"],
            "requested_by": plan["requested_by"],
            "created_by": plan["created_by"],
            "created_at": plan["created_at"],
            "updated_at": plan["updated_at"],
            "closed_at": plan["closed_at"],
            "ended": plan["status"] in (
                PLAN_SUCCEEDED, PLAN_CLOSED_CLEAN, PLAN_CLOSED_RESIDUAL
            ),
            "stage_count": len(stages),
            "current_stage_no": current_stage_no,
            "awaiting_health_stage_no": waiting_stage_no,
            "stages": stage_payload,
            "reserved_resources": reserved_resources,
        }
