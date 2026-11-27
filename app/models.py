"""Pydantic request models with tolerant aliases for common API naming styles."""

from __future__ import annotations

from typing import Annotated, Any, Dict, List, Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator


class OperationSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    name: Annotated[
        str,
        Field(
            min_length=1,
            validation_alias=AliasChoices(
                "name",
                "operation_name",
                "task_name",
                "operation_id",
                "task_id",
                "operation",
                "op",
                "task",
                "key",
                "id",
            ),
        ),
    ]
    resource_name: Annotated[
        str,
        Field(
            min_length=1,
            validation_alias=AliasChoices("resource_name", "resource", "resource_id"),
        ),
    ]
    depends_on: Annotated[
        List[str],
        Field(
            default_factory=list,
            validation_alias=AliasChoices(
                "depends_on",
                "dependencies",
                "prerequisites",
                "prerequisite_operations",
                "preconditions",
                "predecessors",
                "needs",
                "requires",
                "after",
            ),
        ),
    ]
    compensatable: Annotated[
        bool,
        Field(
            default=False,
            validation_alias=AliasChoices(
                "compensatable",
                "can_compensate",
                "support_compensation",
                "supports_compensation",
                "compensation_supported",
                "rollback_supported",
            ),
        ),
    ] = False

    @field_validator("name", "resource_name")
    @classmethod
    def strip_names(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value

    @field_validator("depends_on", mode="before")
    @classmethod
    def _deps_to_list(cls, value: Any) -> Any:
        if value is None:
            return []
        if isinstance(value, str):
            return [value]
        if isinstance(value, (list, tuple)):
            normalized: list[Any] = []
            for item in value:
                if isinstance(item, dict):
                    for key in (
                        "name",
                        "operation_name",
                        "operation",
                        "op",
                        "task_id",
                        "id",
                        "prerequisite",
                        "prerequisite_name",
                    ):
                        if key in item and item[key] is not None:
                            normalized.append(item[key])
                            break
                    else:
                        raise ValueError("dependency object is missing an operation name/id")
                else:
                    normalized.append(item)
            return normalized
        return value


class BatchCreate(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("id", "batch_id", "key", "batch_key", "release_id"),
        ),
    ] = None
    name: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("name", "batch_name", "release_name", "title"),
        ),
    ] = None
    operations: Annotated[
        List[OperationSpec],
        Field(
            min_length=1,
            validation_alias=AliasChoices(
                "operations",
                "ops",
                "tasks",
                "steps",
                "actions",
                "items",
                "release_operations",
            ),
        ),
    ]
    auto_complete: bool = False

    @model_validator(mode="before")
    @classmethod
    def _accept_bare_list(cls, data: Any) -> Any:
        if isinstance(data, list):
            return {"operations": data}
        return data

    @field_validator("id")
    @classmethod
    def strip_id(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None


class ClaimRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    executor_ref: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "executor_ref", "executor_id", "worker", "worker_id", "claimed_by"
            ),
        ),
    ] = None
    attempt_id: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "attempt_id",
                "attempt_number",
                "attempt_no",
                "client_attempt_id",
                "idempotency_key",
            ),
        ),
    ] = None

    @field_validator("attempt_id", mode="before")
    @classmethod
    def stringify_attempt(cls, value: Any) -> Optional[str]:
        if value is None:
            return None
        return str(value)


class ReportRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    outcome: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("outcome", "status", "result", "state", "report"),
        ),
    ] = None
    attempt_id: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("attempt_id", "attempt_number", "attempt_no"),
        ),
    ] = None
    message: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("message", "note", "error", "detail"),
        ),
    ] = None
    executor_ref: Optional[str] = None
    success: Optional[bool] = None
    executed: Optional[bool] = None
    unknown: Optional[bool] = None

    @field_validator("attempt_id", mode="before")
    @classmethod
    def stringify_attempt(cls, value: Any) -> Optional[str]:
        if value is None:
            return None
        return str(value)


class TerminateRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    reason: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("reason", "message", "note"),
        ),
    ] = None
    requested_by: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "requested_by", "requestedBy", "by", "operator"
            ),
        ),
    ] = None


class ManualActionRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    accepted_by: Annotated[
        Optional[str],
        Field(
            default="human",
            validation_alias=AliasChoices(
                "accepted_by", "reported_by", "reportedBy", "by", "operator"
            ),
        ),
    ] = "human"
    note: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("note", "reason", "message"),
        ),
    ] = None


class AcceptResidualRequest(ManualActionRequest):
    include_prerequisites: Annotated[
        bool,
        Field(
            default=True,
            validation_alias=AliasChoices(
                "include_prerequisites",
                "with_prerequisites",
                "include_dependencies",
                "with_dependencies",
            ),
        ),
    ] = True


class SimulatorRunRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    outcomes: Dict[str, str] = Field(default_factory=dict)
    fail_compensation: List[str] = Field(default_factory=list)
    unknown_compensation: List[str] = Field(default_factory=list)
    max_steps: int = 1000
    actor: str = "local-simulator"
