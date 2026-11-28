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
    artifact_version: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "artifact_version",
                "artifact_version_id",
                "artifact",
                "artifact_id",
                "version_id",
                "release_version",
                "artifact_ref",
            ),
        ),
    ] = None

    @field_validator("name", "resource_name")
    @classmethod
    def strip_names(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value

    @field_validator("artifact_version")
    @classmethod
    def strip_artifact(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None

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


ARTIFACT_VERSION_PATTERN = r"^[A-Za-z0-9_.:@+-]+$"


class ArtifactRegister(BaseModel):
    """Register an immutable artifact version in the local catalog.

    A version id is never reusable: once registered (even after retirement and
    simulated reclamation) the same id cannot be registered again.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    version_id: Annotated[
        str,
        Field(
            min_length=1,
            max_length=200,
            validation_alias=AliasChoices(
                "version_id",
                "id",
                "version",
                "artifact_version",
                "artifact_version_id",
                "artifact_id",
                "key",
            ),
        ),
    ]
    name: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("name", "label", "description", "title"),
        ),
    ] = None
    depends_on: Annotated[
        List[str],
        Field(
            default_factory=list,
            validation_alias=AliasChoices(
                "depends_on",
                "dependencies",
                "depends",
                "requires",
                "prerequisites",
                "based_on",
                "parent_versions",
            ),
        ),
    ]

    @field_validator("version_id")
    @classmethod
    def strip_version(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        import re as _re

        if not _re.fullmatch(ARTIFACT_VERSION_PATTERN, value):
            raise ValueError(
                "must contain only letters, digits and _ . : @ + - (no '/')"
            )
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
                        "version_id",
                        "version",
                        "id",
                        "artifact_version",
                        "artifact_version_id",
                        "artifact_id",
                        "name",
                    ):
                        if key in item and item[key] is not None:
                            normalized.append(item[key])
                            break
                    else:
                        raise ValueError("dependency object is missing a version id")
                else:
                    normalized.append(item)
            return normalized
        return value

    @field_validator("depends_on")
    @classmethod
    def strip_deps(cls, value: List[str]) -> List[str]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for dep in value:
            dep = str(dep).strip()
            if not dep:
                continue
            if dep in seen:
                continue
            seen.add(dep)
            cleaned.append(dep)
        return cleaned


class ArtifactActionRequest(BaseModel):
    """Body for retire / simulated reclaim operations."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    acted_by: Annotated[
        Optional[str],
        Field(
            default="human",
            validation_alias=AliasChoices(
                "acted_by",
                "retired_by",
                "reclaimed_by",
                "accepted_by",
                "by",
                "operator",
                "requested_by",
            ),
        ),
    ] = "human"
    note: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("note", "reason", "message", "comment"),
        ),
    ] = None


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
    oncall_group: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "oncall_group",
                "duty_group",
                "group",
                "group_name",
                "team",
                "shift_group",
                "reservation_group",
            ),
        ),
    ] = None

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

    @field_validator("oncall_group")
    @classmethod
    def strip_oncall_group(cls, value: Optional[str]) -> Optional[str]:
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
    # Used by the rollout-plan simulator: stage number (as a string) or batch id
    # mapped to "PASS"/"FAIL".  Stages without an entry default to PASS.
    plan_health: Dict[str, str] = Field(default_factory=dict)


class DutyWindowSpec(BaseModel):
    """A recurring weekly duty window, in UTC.

    ``start``/``end`` are either ISO timestamps (a one-off window) or weekday
    plus ``HH:MM`` values.  ``days`` uses Monday=0 .. Sunday=6, or weekday names
    / three letter abbreviations.  An end clock earlier than the start clock
    means the window crosses midnight into the following day.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    start: Any = Field(
        default=None,
        validation_alias=AliasChoices(
            "start", "start_at", "start_time", "from", "window_start", "begin"
        ),
    )
    end: Any = Field(
        default=None,
        validation_alias=AliasChoices(
            "end", "end_at", "end_time", "until", "window_end", "finish"
        ),
    )
    days: Annotated[
        List[Any],
        Field(
            default_factory=list,
            validation_alias=AliasChoices(
                "days", "weekdays", "day_of_week", "dow", "weekday"
            ),
        ),
    ]
    group: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("group", "oncall_group", "team", "group_name"),
        ),
    ] = None

    @field_validator("days", mode="before")
    @classmethod
    def _days_to_list(cls, value: Any) -> Any:
        if value is None:
            return []
        if isinstance(value, (str, int)):
            return [value]
        return value

    @model_validator(mode="before")
    @classmethod
    def _accept_pair_list(cls, data: Any) -> Any:
        if isinstance(data, (list, tuple)):
            if len(data) != 2:
                raise ValueError("A window pair must contain exactly [start, end].")
            return {"start": data[0], "end": data[1]}
        return data


class OncallGroupConfig(BaseModel):
    """Configuration for one on-call group.

    ``duty_windows`` accepts either one-off ISO windows
    (``{"start": "...", "end": "..."}``) or recurring windows with ``days`` and
    ``HH:MM`` clock values.  ``max_concurrent_reservations`` caps how many
    *active reservations* the group may hold in the same minute.
    ``max_concurrent_runs`` is the separate cap on actually running batches.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    name: Annotated[
        Optional[str],
        Field(default=None, validation_alias=AliasChoices("name", "group_name", "id")),
    ] = None
    duty_windows: Annotated[
        Optional[List[DutyWindowSpec]],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "duty_windows",
                "windows",
                "oncall_windows",
                "shifts",
                "duty_window",
                "window",
            ),
        ),
    ] = None
    max_concurrent_reservations: Annotated[
        Optional[int],
        Field(
            default=None,
            ge=0,
            validation_alias=AliasChoices(
                "max_concurrent_reservations",
                "max_reservations",
                "reservation_limit",
                "max_concurrent_batches",
                "max_batches",
                "concurrency_limit",
                "limit",
                "max_concurrent",
            ),
        ),
    ] = None

    max_concurrent_runs: Annotated[
        Optional[int],
        Field(
            default=None,
            ge=0,
            validation_alias=AliasChoices(
                "max_concurrent_runs",
                "run_limit",
                "max_running",
                "max_active_runs",
                "runtime_limit",
            ),
        ),
    ] = None

    @field_validator("duty_windows", mode="before")
    @classmethod
    def _single_window_to_list(cls, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, dict):
            return [value]
        if isinstance(value, (list, tuple)) and len(value) == 2 and not isinstance(
            value[0], (dict, list, tuple)
        ):
            return [value]
        return value

    @field_validator("name")
    @classmethod
    def strip_group_name(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None

    @model_validator(mode="before")
    @classmethod
    def _single_batch_limit(cls, data: Any) -> Any:
        """A single cap is a cap on both reservations and actual runs."""

        if not isinstance(data, dict):
            return data
        normalized = dict(data)
        generic = None
        for key in (
            "max_concurrent_batches",
            "max_batches",
            "concurrency_limit",
            "limit",
            "max_concurrent",
        ):
            if normalized.get(key) is not None:
                generic = normalized[key]
                break
        if generic is None:
            return normalized
        normalized.setdefault("max_concurrent_reservations", generic)
        normalized.setdefault("max_concurrent_runs", generic)
        return normalized


class ReservationTimingFields(BaseModel):
    """Shared timing payload for reservation create/update."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    start: Any = Field(
        default=None,
        validation_alias=AliasChoices(
            "start",
            "start_at",
            "starts_at",
            "start_time",
            "window_start",
            "from",
            "not_before",
            "eligible_from",
            "earliest_start",
        ),
    )
    end: Any = Field(
        default=None,
        validation_alias=AliasChoices(
            "end",
            "end_at",
            "ends_at",
            "end_time",
            "window_end",
            "until",
            "deadline",
            "latest_end",
        ),
    )
    duration: Any = Field(default=None)
    duration_minutes: Annotated[
        Optional[float],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "duration_minutes",
                "expected_duration_minutes",
                "estimated_minutes",
                "estimated_duration_minutes",
                "expected_minutes",
            ),
        ),
    ] = None
    duration_seconds: Annotated[
        Optional[float],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "duration_seconds",
                "expected_duration_seconds",
                "estimated_seconds",
            ),
        ),
    ] = None
    oncall_group: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "oncall_group",
                "duty_group",
                "group",
                "group_name",
                "team",
                "shift_group",
            ),
        ),
    ] = None

    @model_validator(mode="before")
    @classmethod
    def _duration_alias_to_minutes(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        normalized = dict(data)
        if normalized.get("duration") is not None:
            return normalized
        # Tolerate aliases that carry their unit in the key name.
        for key in (
            "expected_duration",
            "estimated_duration",
            "estimated_minutes",
            "duration_mins",
            "minutes",
            "eta_minutes",
        ):
            if key in normalized and normalized[key] is not None:
                normalized["duration_minutes"] = normalized[key]
                return normalized
        return normalized

    @field_validator("oncall_group")
    @classmethod
    def strip_group(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None


class ReservationCreate(ReservationTimingFields):
    pass


class ReservationUpdate(ReservationTimingFields):
    pass


class RolloutStageSpec(BaseModel):
    """One stage of a staged rollout plan, bound to a single existing batch."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    batch_id: Annotated[
        str,
        Field(
            min_length=1,
            validation_alias=AliasChoices(
                "batch_id", "batch", "id", "release_id", "member_batch_id"
            ),
        ),
    ]

    @field_validator("batch_id")
    @classmethod
    def strip_batch(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value


class RolloutPlanCreate(BaseModel):
    """Create and atomically start a staged rollout plan.

    Stages are executed in the given order; each stage is one existing batch.
    All stage batches must be unfinished, unclaimed by any plan, and use
    pairwise disjoint resources.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("id", "plan_id", "key", "rollout_id"),
        ),
    ] = None
    name: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("name", "plan_name", "title", "label"),
        ),
    ] = None
    stages: Annotated[
        List[RolloutStageSpec],
        Field(
            min_length=1,
            validation_alias=AliasChoices(
                "stages",
                "batches",
                "rollout_stages",
                "phases",
                "steps",
                "members",
            ),
        ),
    ]
    created_by: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "created_by", "requested_by", "by", "operator", "actor"
            ),
        ),
    ] = None

    @model_validator(mode="before")
    @classmethod
    def _accept_bare_list(cls, data: Any) -> Any:
        if isinstance(data, list):
            return {"stages": data}
        return data

    @field_validator("id")
    @classmethod
    def strip_id(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None

    @field_validator("stages", mode="before")
    @classmethod
    def _string_stage_to_object(cls, value: Any) -> Any:
        if isinstance(value, (list, tuple)):
            normalized = []
            for item in value:
                if isinstance(item, str):
                    normalized.append({"batch_id": item})
                else:
                    normalized.append(item)
            return normalized
        return value


class RolloutHealthRequest(BaseModel):
    """Health verdict for the stage that is waiting for a health conclusion."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    verdict: Annotated[
        str,
        Field(
            validation_alias=AliasChoices(
                "verdict", "health", "outcome", "result", "conclusion", "decision"
            )
        ),
    ]
    reason: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices("reason", "note", "message", "comment"),
        ),
    ] = None
    decided_by: Annotated[
        Optional[str],
        Field(
            default=None,
            validation_alias=AliasChoices(
                "decided_by", "acted_by", "accepted_by", "by", "operator", "actor"
            ),
        ),
    ] = None

    @field_validator("verdict")
    @classmethod
    def normalize_verdict(cls, value: str) -> str:
        raw = (value or "").strip().lower().replace("-", "_").replace(" ", "_")
        passed = {"pass", "passed", "healthy", "ok", "success", "succeeded", "good", "通过", "健康"}
        failed = {"fail", "failed", "unhealthy", "error", "bad", "不通过", "不健康", "失败"}
        if raw in passed:
            return "PASS"
        if raw in failed:
            return "FAIL"
        raise ValueError("verdict must be PASS or FAIL.")


class RolloutTerminateRequest(BaseModel):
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
                "requested_by", "requestedBy", "by", "operator", "actor"
            ),
        ),
    ] = None
