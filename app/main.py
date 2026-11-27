"""FastAPI application entry point."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .models import (
    AcceptResidualRequest,
    BatchCreate,
    ClaimRequest,
    ManualActionRequest,
    ReportRequest,
    SimulatorRunRequest,
    TerminateRequest,
)
from .service import ApiError, ReleaseService
from .simulator import run_all, run_compensation, run_forward


def create_app(db_path: Optional[str] = None) -> FastAPI:
    service = ReleaseService(db_path)
    database_path = service.db_path

    app = FastAPI(
        title="Release Batch Recovery Service",
        version="1.0.0",
        description=(
            "Records simulated release operations, resource occupancy, explicit "
            "attempt reports, compensation, manual restoration and residual acceptance."
        ),
    )
    app.state.service = service
    app.state.db_path = database_path

    @app.exception_handler(ApiError)
    async def api_error_handler(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "details": exc.details,
                }
            },
        )

    @app.get("/")
    def root() -> dict[str, Any]:
        return {
            "service": "release-batch-recovery",
            "version": "1.0.0",
            "docs": "/docs",
            "health": "/health",
        }

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    # ------------------------------------------------------------------
    # Batches
    # ------------------------------------------------------------------

    @app.post("/batches", status_code=201)
    def create_batch(payload: BatchCreate) -> dict[str, Any]:
        return service.create_batch(payload)

    @app.get("/batches")
    def list_batches(limit: int = 100) -> list[dict[str, Any]]:
        return service.list_batches(limit=limit)

    @app.get("/batches/{batch_ref}")
    def get_batch(batch_ref: str) -> dict[str, Any]:
        return service.get_batch(batch_ref)

    @app.get("/batches/{batch_ref}/operations/{op_ref}")
    def get_batch_operation(batch_ref: str, op_ref: str) -> dict[str, Any]:
        return service.get_batch_operation(batch_ref, op_ref)

    @app.post("/batches/{batch_ref}/complete")
    def complete_batch(batch_ref: str, payload: Optional[ManualActionRequest] = None) -> dict[str, Any]:
        by = payload.accepted_by if payload else None
        return service.complete(batch_ref, requested_by=by)

    @app.post("/batches/{batch_ref}/terminate")
    def terminate_batch(
        batch_ref: str, payload: Optional[TerminateRequest] = None
    ) -> dict[str, Any]:
        return service.terminate(batch_ref, payload)

    # ------------------------------------------------------------------
    # Nested operation actions
    # ------------------------------------------------------------------

    @app.post("/batches/{batch_ref}/operations/{op_ref}/claim")
    def claim_operation(
        batch_ref: str,
        op_ref: str,
        response: Response,
        payload: Optional[ClaimRequest] = None,
    ) -> dict[str, Any]:
        result = service.claim_forward(batch_ref, op_ref, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @app.post("/batches/{batch_ref}/operations/{op_ref}/report")
    def report_operation(
        batch_ref: str, op_ref: str, payload: ReportRequest
    ) -> dict[str, Any]:
        return service.report_operation_forward(batch_ref, op_ref, payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/compensation-claims")
    def claim_compensation(
        batch_ref: str,
        op_ref: str,
        response: Response,
        payload: Optional[ClaimRequest] = None,
    ) -> dict[str, Any]:
        result = service.claim_compensation(batch_ref, op_ref, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @app.post("/batches/{batch_ref}/operations/{op_ref}/compensation/report")
    def report_nested_compensation(
        batch_ref: str, op_ref: str, payload: ReportRequest
    ) -> dict[str, Any]:
        return service.report_operation_compensation(batch_ref, op_ref, payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/rollback-result")
    def rollback_result_alias(
        batch_ref: str, op_ref: str, payload: ReportRequest
    ) -> dict[str, Any]:
        return service.report_operation_compensation(batch_ref, op_ref, payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/compensate")
    def compensate_alias(
        batch_ref: str,
        op_ref: str,
        response: Response,
        payload: Optional[ReportRequest] = None,
    ) -> dict[str, Any]:
        # With an outcome this is a direct simulated/executor report; without
        # one it creates a compensation claim.
        if payload is not None and (payload.outcome or payload.success is not None or payload.unknown is True):
            return service.report_operation_compensation(batch_ref, op_ref, payload)
        claim_payload = ClaimRequest(
            executor_ref=payload.executor_ref if payload else None,
            attempt_id=payload.attempt_id if payload else None,
        )
        result = service.claim_compensation(batch_ref, op_ref, claim_payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @app.post("/reports")
    def top_level_forward_report(payload: ReportRequest) -> dict[str, Any]:
        if not payload.attempt_id:
            raise ApiError(400, "MISSING_ATTEMPT_ID", "attempt_id is required.")
        return service.report_forward(str(payload.attempt_id), payload)

    @app.post("/compensation-reports")
    def top_level_compensation_report(payload: ReportRequest) -> dict[str, Any]:
        if not payload.attempt_id:
            raise ApiError(400, "MISSING_ATTEMPT_ID", "attempt_id is required.")
        return service.report_compensation(str(payload.attempt_id), payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/manual-restore")
    def manual_restore(
        batch_ref: str,
        op_ref: str,
        payload: Optional[ManualActionRequest] = None,
    ) -> dict[str, Any]:
        return service.manual_restore(batch_ref, op_ref, payload)

    # Friendly aliases.
    @app.post("/batches/{batch_ref}/operations/{op_ref}/restore")
    def restore_alias(
        batch_ref: str,
        op_ref: str,
        payload: Optional[ManualActionRequest] = None,
    ) -> dict[str, Any]:
        return service.manual_restore(batch_ref, op_ref, payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/accept-residual")
    def accept_residual(
        batch_ref: str,
        op_ref: str,
        payload: Optional[AcceptResidualRequest] = None,
    ) -> dict[str, Any]:
        return service.accept_residual(batch_ref, op_ref, payload)

    @app.post("/batches/{batch_ref}/operations/{op_ref}/accept-residue")
    def accept_residue_alias(
        batch_ref: str,
        op_ref: str,
        payload: Optional[AcceptResidualRequest] = None,
    ) -> dict[str, Any]:
        return service.accept_residual(batch_ref, op_ref, payload)

    # ------------------------------------------------------------------
    # Flat operation/attempt endpoints
    # ------------------------------------------------------------------

    @app.get("/operations/{operation_id}")
    def get_operation(operation_id: str) -> dict[str, Any]:
        return service.get_operation(operation_id)

    @app.post("/operations/{operation_id}/claim")
    def flat_claim(
        operation_id: str,
        response: Response,
        payload: Optional[ClaimRequest] = None,
    ) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        result = service.claim_forward(batch_id, op_id, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @app.post("/operations/{operation_id}/report")
    def flat_report(operation_id: str, payload: ReportRequest) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        return service.report_operation_forward(batch_id, op_id, payload)

    @app.post("/operations/{operation_id}/compensation-claim")
    def flat_comp_claim(
        operation_id: str,
        response: Response,
        payload: Optional[ClaimRequest] = None,
    ) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        result = service.claim_compensation(batch_id, op_id, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @app.post("/operations/{operation_id}/compensation/report")
    def flat_comp_report(operation_id: str, payload: ReportRequest) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        return service.report_operation_compensation(batch_id, op_id, payload)

    @app.post("/operations/{operation_id}/manual-restore")
    def flat_manual_restore(
        operation_id: str, payload: Optional[ManualActionRequest] = None
    ) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        return service.manual_restore(batch_id, op_id, payload)

    @app.post("/operations/{operation_id}/accept-residual")
    def flat_accept_residual(
        operation_id: str, payload: Optional[AcceptResidualRequest] = None
    ) -> dict[str, Any]:
        batch_id, op_id = service.resolve_flat_operation(operation_id)
        return service.accept_residual(batch_id, op_id, payload)

    @app.get("/attempts/{attempt_id}")
    def get_attempt(attempt_id: str) -> dict[str, Any]:
        return service.get_attempt(attempt_id)

    @app.post("/attempts/{attempt_id}/report")
    def report_attempt(attempt_id: str, payload: ReportRequest) -> dict[str, Any]:
        return service.report_forward(attempt_id, payload)

    @app.get("/compensation-attempts/{attempt_id}")
    def get_comp_attempt(attempt_id: str) -> dict[str, Any]:
        return service.get_compensation_attempt(attempt_id)

    @app.post("/compensation-attempts/{attempt_id}/report")
    def report_comp_attempt(attempt_id: str, payload: ReportRequest) -> dict[str, Any]:
        return service.report_compensation(attempt_id, payload)

    # ------------------------------------------------------------------
    # Resources
    # ------------------------------------------------------------------

    @app.get("/resources")
    def resources(all: bool = False) -> list[dict[str, Any]]:  # noqa: A002
        return service.list_resources(include_released=all)

    @app.get("/resources/{resource_name}")
    def resource_detail(resource_name: str) -> dict[str, Any]:
        return service.get_resource(resource_name)

    @app.get("/batches/{batch_ref}/events")
    def batch_events(batch_ref: str, limit: int = 200) -> list[dict[str, Any]]:
        return service.list_events(batch_ref, limit=limit)

    # ------------------------------------------------------------------
    # Local deterministic simulator endpoints (no real deployment/commands)
    # ------------------------------------------------------------------

    @app.post("/simulator/batches/{batch_ref}/run-forward")
    def sim_forward(
        batch_ref: str, payload: Optional[SimulatorRunRequest] = None
    ) -> dict[str, Any]:
        return run_forward(service, batch_ref, payload)

    @app.post("/simulator/batches/{batch_ref}/run-compensation")
    def sim_compensation(
        batch_ref: str, payload: Optional[SimulatorRunRequest] = None
    ) -> dict[str, Any]:
        return run_compensation(service, batch_ref, payload)

    @app.post("/simulator/batches/{batch_ref}/run-all")
    def sim_all(
        batch_ref: str, payload: Optional[SimulatorRunRequest] = None
    ) -> dict[str, Any]:
        return run_all(service, batch_ref, payload)

    # A versioned mirror of the stable API.
    v1 = APIRouter(prefix="/api/v1")

    @v1.post("/batches", status_code=201)
    def v1_create(payload: BatchCreate) -> dict[str, Any]:
        return service.create_batch(payload)

    @v1.get("/batches")
    def v1_list(limit: int = 100) -> list[dict[str, Any]]:
        return service.list_batches(limit)

    @v1.get("/batches/{batch_ref}")
    def v1_get(batch_ref: str) -> dict[str, Any]:
        return service.get_batch(batch_ref)

    @v1.post("/batches/{batch_ref}/terminate")
    def v1_terminate(batch_ref: str, payload: Optional[TerminateRequest] = None) -> dict[str, Any]:
        return service.terminate(batch_ref, payload)

    @v1.post("/batches/{batch_ref}/complete")
    def v1_complete(batch_ref: str, payload: Optional[ManualActionRequest] = None) -> dict[str, Any]:
        return service.complete(batch_ref, payload.accepted_by if payload else None)

    @v1.post("/batches/{batch_ref}/operations/{op_ref}/claim")
    def v1_claim(
        batch_ref: str, op_ref: str, response: Response, payload: Optional[ClaimRequest] = None
    ) -> dict[str, Any]:
        result = service.claim_forward(batch_ref, op_ref, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @v1.post("/batches/{batch_ref}/operations/{op_ref}/report")
    def v1_report(batch_ref: str, op_ref: str, payload: ReportRequest) -> dict[str, Any]:
        return service.report_operation_forward(batch_ref, op_ref, payload)

    @v1.post("/attempts/{attempt_id}/report")
    def v1_attempt_report(attempt_id: str, payload: ReportRequest) -> dict[str, Any]:
        return service.report_forward(attempt_id, payload)

    @v1.post("/batches/{batch_ref}/operations/{op_ref}/compensation-claims")
    def v1_comp_claim(
        batch_ref: str, op_ref: str, response: Response, payload: Optional[ClaimRequest] = None
    ) -> dict[str, Any]:
        result = service.claim_compensation(batch_ref, op_ref, payload)
        response.status_code = result.pop("status_code", 201)
        return result

    @v1.post("/compensation-attempts/{attempt_id}/report")
    def v1_comp_report(attempt_id: str, payload: ReportRequest) -> dict[str, Any]:
        return service.report_compensation(attempt_id, payload)

    @v1.post("/batches/{batch_ref}/operations/{op_ref}/manual-restore")
    def v1_manual(
        batch_ref: str, op_ref: str, payload: Optional[ManualActionRequest] = None
    ) -> dict[str, Any]:
        return service.manual_restore(batch_ref, op_ref, payload)

    @v1.post("/batches/{batch_ref}/operations/{op_ref}/accept-residual")
    def v1_residual(
        batch_ref: str, op_ref: str, payload: Optional[AcceptResidualRequest] = None
    ) -> dict[str, Any]:
        return service.accept_residual(batch_ref, op_ref, payload)

    @v1.get("/resources")
    def v1_resources(all: bool = False) -> list[dict[str, Any]]:  # noqa: A002
        return service.list_resources(all)

    app.include_router(v1)

    # Compatibility aliases for teams that name the aggregate "release batch".
    # Keep the original routes canonical and expose the same endpoints under
    # /release-batches and /api/v1/release-batches.
    from fastapi.routing import APIRoute

    for route in list(app.routes):
        if not isinstance(route, APIRoute) or "/batches" not in route.path:
            continue
        if "/release-batches" in route.path:
            continue
        alias_path = route.path.replace("/batches", "/release-batches", 1)
        app.add_api_route(
            alias_path,
            route.endpoint,
            methods=sorted(route.methods or {"GET"}),
            status_code=route.status_code,
            response_model=route.response_model,
            name=f"release_batch_alias_{route.name}",
            include_in_schema=False,
        )

    return app


app = create_app()
