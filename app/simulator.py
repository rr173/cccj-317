"""Deterministic in-process simulator.

It deliberately performs no deployment action and starts no shell commands.
Tests/demos use it to drive the same claim/report API semantics as a real
executor adapter would.
"""

from __future__ import annotations

from typing import Any, Optional

from .models import ClaimRequest, ReportRequest, SimulatorRunRequest
from .service import ReleaseService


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

    for _ in range(req.max_steps):
        batch = service.get_batch(batch_ref)
        if batch["status"] != "ACTIVE":
            break
        candidate = next((op for op in batch["operations"] if op["can_claim_forward"]), None)
        if candidate is None:
            break

        claim = service.claim_forward(
            batch_ref,
            candidate["name"],
            ClaimRequest(executor_ref=req.actor),
        )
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
    return {"steps": steps, "batch": final}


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
    return {
        "forward_steps": forward["steps"],
        "compensation_steps": compensation["steps"],
        "batch": compensation["batch"],
    }
