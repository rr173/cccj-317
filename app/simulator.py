"""Deterministic in-process simulator.

It deliberately performs no deployment action and starts no shell commands.
Tests/demos use it to drive the same claim/report API semantics as a real
executor adapter would.
"""

from __future__ import annotations

from typing import Any, Optional

from .models import (
    ClaimRequest,
    ReportRequest,
    RolloutHealthRequest,
    SimulatorRunRequest,
)
from .service import ApiError, ReleaseService


def _outcome_for(name: str, outcomes: dict[str, str]) -> str:
    raw = outcomes.get(name, outcomes.get("*", "success"))
    raw = (raw or "success").lower().replace("-", "_")
    if raw in {"ok", "done", "complete", "completed", "success", "succeeded"}:
        return "SUCCEEDED"
    if raw in {"not_executed", "not_run", "skipped", "did_not_run"}:
        return "NOT_EXECUTED"
    if raw in {"unknown", "timeout", "timed_out"}:
        return "UNKNOWN"
    return raw.upper()


def run_forward(
    service: ReleaseService,
    batch_ref: str,
    req: Optional[SimulatorRunRequest] = None,
) -> dict[str, Any]:
    req = req or SimulatorRunRequest()
    steps: list[dict[str, Any]] = []
    blocked: Optional[dict[str, Any]] = None

    for _ in range(req.max_steps):
        batch = service.get_batch(batch_ref)
        if batch["status"] != "ACTIVE":
            break
        candidate = next((op for op in batch["operations"] if op["can_claim_forward"]), None)
        if candidate is None:
            # A DAG-ready operation may still be blocked purely by its
            # reservation.  Surface that instead of silently doing nothing.
            ready = next(
                (
                    op
                    for op in batch["operations"]
                    if op["forward_status"] == "PENDING"
                    and all(
                        next(
                            d for d in batch["operations"] if d["name"] == dep
                        )["forward_status"]
                        == "SUCCEEDED"
                        for dep in op["depends_on"]
                    )
                ),
                None,
            )
            if ready is not None and ready["claim_blockers"]:
                # The only remaining blocker is artifact retirement; surface it
                # rather than retrying a claim the service will keep rejecting.
                blocked = {
                    "code": "ARTIFACT_RETIRED",
                    "message": "The target artifact version cannot be installed by a new claim.",
                    "details": {
                        "operation": ready["name"],
                        "blockers": ready["claim_blockers"],
                    },
                }
                break
            if ready is not None:
                blocked = service.forward_claim_blocker(batch_ref, ready["name"])
                if blocked is not None:
                    break
            break

        try:
            claim = service.claim_forward(
                batch_ref,
                candidate["name"],
                ClaimRequest(executor_ref=req.actor),
            )
        except ApiError as exc:
            if exc.code in {
                "RESERVATION_REQUIRED",
                "RESERVATION_NOT_STARTED",
                "RESERVATION_WINDOW_ENDED",
                "GROUP_RUN_LIMIT_REACHED",
                "RESERVATION_CONFLICT",
                "ARTIFACT_RETIRED",
                "STAGE_NOT_ACTIVE",
                "ROLLOUT_PLAN_FORWARD_CLOSED",
            }:
                # Reservation/artifact/rollout-gated work simply waits; this is
                # not a failure and nothing is consumed.
                blocked = {"code": exc.code, "message": exc.message, "details": exc.details}
                break
            raise
        attempt_id = claim["attempt_id"]
        outcome = _outcome_for(candidate["name"], req.outcomes)
        report = service.report_forward(
            attempt_id,
            ReportRequest(outcome=outcome, executor_ref=req.actor, message="local simulator"),
        )
        steps.append(
            {
                "operation": candidate["name"],
                "attempt_id": attempt_id,
                "outcome": outcome,
            }
        )
        if outcome == "NOT_EXECUTED":
            # Service has opened rollback; no further positive claim is legal.
            break

    final = service.get_batch(batch_ref)
    if (
        final["status"] == "ACTIVE"
        and all(op["forward_status"] == "SUCCEEDED" for op in final["operations"])
        and not final.get("rollout_plan")
    ):
        final = service.complete(batch_ref, requested_by=req.actor)
    result: dict[str, Any] = {"steps": steps, "batch": final}
    if blocked is not None:
        result["blocked"] = blocked
    return result


def run_compensation(
    service: ReleaseService,
    batch_ref: str,
    req: Optional[SimulatorRunRequest] = None,
) -> dict[str, Any]:
    req = req or SimulatorRunRequest()
    fail = set(req.fail_compensation)
    unknown = set(req.unknown_compensation)
    steps: list[dict[str, Any]] = []

    for _ in range(req.max_steps):
        batch = service.get_batch(batch_ref)
        if batch["status"] not in {"ROLLING_BACK"}:
            break

        # Only never-attempted PENDING compensation is auto-driven. FAILED or
        # UNKNOWN attempts wait for explicit retry/report or a human decision.
        candidate = next(
            (
                op
                for op in batch["operations"]
                if op["compensation_eligible"]
                and op["compensatable"]
                and op["compensation_status"] == "PENDING"
            ),
            None,
        )
        if candidate is None:
            break

        try:
            claim = service.claim_compensation(
                batch_ref,
                candidate["name"],
                ClaimRequest(executor_ref=req.actor),
            )
        except ApiError as exc:
            if exc.code == "ROLLOUT_STAGE_ORDER":
                # A plan rollback disposes stages back-to-front; this batch's
                # turn has not come yet, so the simulator waits.
                return {
                    "steps": steps,
                    "batch": service.get_batch(batch_ref),
                    "blocked": {
                        "code": exc.code,
                        "message": exc.message,
                        "details": exc.details,
                    },
                }
            raise
        attempt_id = claim["compensation_attempt_id"]
        if candidate["name"] in unknown:
            outcome = "UNKNOWN"
        elif candidate["name"] in fail:
            outcome = "FAILED"
        else:
            outcome = "SUCCEEDED"

        service.report_compensation(
            attempt_id,
            ReportRequest(outcome=outcome, executor_ref=req.actor, message="local simulator"),
        )
        steps.append(
            {
                "operation": candidate["name"],
                "compensation_attempt_id": attempt_id,
                "outcome": outcome,
            }
        )

    final = service.get_batch(batch_ref)
    return {"steps": steps, "batch": final}


def run_all(
    service: ReleaseService,
    batch_ref: str,
    req: Optional[SimulatorRunRequest] = None,
) -> dict[str, Any]:
    forward = run_forward(service, batch_ref, req)
    compensation = run_compensation(service, batch_ref, req)
    result: dict[str, Any] = {
        "forward_steps": forward["steps"],
        "compensation_steps": compensation["steps"],
        "batch": compensation["batch"],
    }
    if "blocked" in forward:
        # Compensation/reporting/termination are never limited by the booked
        # window; only the missing positive claims are reported as blocked.
        result["blocked"] = forward["blocked"]
    if "blocked" in compensation:
        result["blocked"] = compensation["blocked"]
    return result


def run_rollout_plan(
    service: ReleaseService,
    plan_ref: str,
    req: Optional[SimulatorRunRequest] = None,
) -> dict[str, Any]:
    """Drive a whole staged rollout plan with the local in-process simulator.

    Each stage's member batch is run forward in order; after every stage the
    caller's health verdict (``plan_health`` mapping stage number/batch id to
    ``PASS``/``FAIL``, defaulting to PASS) is recorded.  A FAIL or an injected
    not-executed result triggers the plan rollback, which is then driven
    back-to-front through the normal compensation rules.
    """

    req = req or SimulatorRunRequest()
    health = dict(getattr(req, "plan_health", None) or {})
    plan = service.get_rollout_plan(plan_ref)
    stage_results: list[dict[str, Any]] = []

    def verdict_for(stage_no: int, batch_id: str) -> str:
        raw = str(
            health.get(str(stage_no), health.get(stage_no, health.get(batch_id, "PASS")))
        ).strip().lower()
        return "FAIL" if raw in {"fail", "failed", "unhealthy", "false", "0"} else "PASS"

    while plan["status"] == "ACTIVE":
        current_no = plan["current_stage_no"]
        if current_no is None:
            break
        stage = next(s for s in plan["stages"] if s["stage_no"] == current_no)
        forward = run_forward(service, stage["batch_id"], req)
        stage_results.append(
            {"stage_no": current_no, "batch_id": stage["batch_id"],
             "forward_steps": forward["steps"], "blocked": forward.get("blocked")}
        )
        if forward.get("blocked"):
            break
        plan = service.get_rollout_plan(plan_ref)
        if plan["awaiting_health_stage_no"] != current_no:
            # An injected not-executed result may have started a rollback.
            break
        service.record_stage_health(
            plan_ref,
            RolloutHealthRequest(verdict=verdict_for(current_no, stage["batch_id"])),
        )
        plan = service.get_rollout_plan(plan_ref)

    # If a rollback is underway, dispose stages back-to-front.  A stage whose
    # turn has not come yet simply reports ROLLOUT_STAGE_ORDER and is retried;
    # skipped stages (nothing ever claimed) are disposed by reconciliation.
    idle_passes = 0
    while plan["status"] == "ROLLING_BACK" and idle_passes < 2:
        progressed = False
        for stage in reversed(plan["stages"]):
            if stage["disposed"]:
                continue
            comp = run_compensation(service, stage["batch_id"], req)
            if comp.get("blocked"):
                # Earlier stage must wait for later stages; keep scanning.
                continue
            if comp["steps"]:
                stage_results.append(
                    {"stage_no": stage["stage_no"], "batch_id": stage["batch_id"],
                     "compensation_steps": comp["steps"]}
                )
                progressed = True
        plan = service.get_rollout_plan(plan_ref)
        idle_passes = 0 if progressed else idle_passes + 1

    return {"plan": service.get_rollout_plan(plan_ref), "stages": stage_results}
