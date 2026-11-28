"""Deterministic in-process simulator.

It deliberately performs no deployment action and starts no shell commands.
Tests/demos use it to drive the same claim/report API semantics as a real
executor adapter would.
"""

from __future__ import annotations

from typing import Any, Optional

from .models import ClaimRequest, ReportRequest, SimulatorRunRequest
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
            }:
                # Reservation-bound or artifact-retired work simply waits; this
                # is not a failure and nothing is consumed.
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
    if final["status"] == "ACTIVE" and all(
        op["forward_status"] == "SUCCEEDED" for op in final["operations"]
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

        claim = service.claim_compensation(
            batch_ref,
            candidate["name"],
            ClaimRequest(executor_ref=req.actor),
        )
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
    return result
