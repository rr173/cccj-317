"""Tests for staged rollout plans (phased canary rollout across batches)."""

from __future__ import annotations

import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.main import create_app  # noqa: E402

T0 = datetime(2026, 11, 27, 9, 0, tzinfo=timezone.utc)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class Clock:
    def __init__(self, value: datetime = T0) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value

    def advance(self, **kwargs: object) -> None:
        self.value = self.value + timedelta(**kwargs)


@pytest.fixture()
def clock() -> Clock:
    return Clock()


@pytest.fixture()
def client(tmp_path: Path) -> TestClient:
    app = create_app(str(tmp_path / "release.db"))
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def timed_client(tmp_path: Path, clock: Clock) -> TestClient:
    app = create_app(str(tmp_path / "release.db"), clock=clock)
    with TestClient(app) as test_client:
        yield test_client


def op(name, resource=None, depends_on=None, compensatable=True, artifact=None):
    body = {
        "name": name,
        "resource_name": resource or f"res-{name}",
        "depends_on": depends_on or [],
        "compensatable": compensatable,
    }
    if artifact:
        body["artifact_version"] = artifact
    return body


def create_batch(client, batch_id, operations, group=None):
    body = {"id": batch_id, "operations": operations}
    if group:
        body["oncall_group"] = group
    resp = client.post("/batches", json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()


def start_plan(client, batches, plan_id="plan-1"):
    resp = client.post(
        "/rollout-plans",
        json={"id": plan_id, "stages": [{"batch_id": b} for b in batches]},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def claim(client, batch_id, name, expect=(200, 201)):
    resp = client.post(f"/batches/{batch_id}/operations/{name}/claim", json={})
    assert resp.status_code in expect, resp.text
    return resp.json()


def report(client, attempt_id, outcome):
    resp = client.post(f"/attempts/{attempt_id}/report", json={"outcome": outcome})
    assert resp.status_code == 200, resp.text
    return resp.json()


def succeed_op(client, batch_id, name):
    c = claim(client, batch_id, name)
    report(client, c["attempt_id"], "SUCCEEDED")
    return c


def get_plan(client, plan_id="plan-1"):
    resp = client.get(f"/rollout-plans/{plan_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()


def stage_map(plan):
    return {s["stage_no"]: s["status"] for s in plan["stages"]}


def make_three_batches(client):
    create_batch(client, "b1", [op("a", "rA"), op("b", "rB", depends_on=["a"])])
    create_batch(client, "b2", [op("c", "rC")])
    create_batch(client, "b3", [op("d", "rD")])


# ----------------------------------------------------------------------
# Plan start validation and atomicity
# ----------------------------------------------------------------------


def test_plan_start_binds_stages_and_reserves_all_resources(client):
    make_three_batches(client)
    plan = start_plan(client, ["b1", "b2", "b3"])
    assert plan["status"] == "ACTIVE"
    assert stage_map(plan) == {1: "ACTIVE", 2: "PENDING", 3: "PENDING"}
    assert sorted(plan["reserved_resources"]) == ["rA", "rB", "rC", "rD"]

    resources = {r["resource_name"]: r for r in client.get("/resources").json()}
    assert resources["rA"]["status"] == "PLAN_RESERVED"
    assert resources["rD"]["status"] == "PLAN_RESERVED"

    detail = client.get("/batches/b2").json()
    assert detail["rollout_plan"] == {
        "rollout_plan_id": "plan-1",
        "plan_status": "ACTIVE",
        "stage_no": 2,
        "stage_status": "PENDING",
        "stage_is_active": False,
    }


def test_plan_start_rejects_overlapping_resources(client):
    create_batch(client, "x", [op("a", "shared")])
    create_batch(client, "y", [op("b", "shared")])
    resp = client.post(
        "/rollout-plans", json={"stages": [{"batch_id": "x"}, {"batch_id": "y"}]}
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "PLAN_RESOURCE_OVERLAP"
    assert client.get("/rollout-plans").json() == []
    assert client.get("/resources").json() == []


def test_plan_start_rejects_duplicate_batch(client):
    create_batch(client, "x", [op("a", "rA")])
    resp = client.post(
        "/rollout-plans", json={"stages": [{"batch_id": "x"}, {"batch_id": "x"}]}
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "DUPLICATE_STAGE_BATCH"
    assert client.get("/resources").json() == []


def test_plan_start_rejects_claimed_and_finished_batches(client):
    create_batch(client, "done", [op("a", "rA")])
    c = claim(client, "done", "a")
    report(client, c["attempt_id"], "SUCCEEDED")
    client.post("/batches/done/complete", json={})

    create_batch(client, "claimed", [op("b", "rB")])
    claim(client, "claimed", "b")

    resp = client.post("/rollout-plans", json={"stages": [{"batch_id": "done"}]})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "BATCH_ALREADY_ENDED"

    resp = client.post("/rollout-plans", json={"stages": [{"batch_id": "claimed"}]})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "BATCH_ALREADY_CLAIMED"
    assert client.get("/rollout-plans").json() == []


def test_plan_start_rejects_batch_already_in_another_plan(client):
    create_batch(client, "x", [op("a", "rA")])
    create_batch(client, "y", [op("b", "rB")])
    start_plan(client, ["x"], plan_id="p1")
    resp = client.post(
        "/rollout-plans", json={"id": "p2", "stages": [{"batch_id": "x"}, {"batch_id": "y"}]}
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "BATCH_BOUND_TO_ANOTHER_PLAN"
    # The second plan must not have reserved y's resource.
    plan = get_plan(client, "p1")
    assert sorted(plan["reserved_resources"]) == ["rA"]


def test_plan_start_rejects_externally_occupied_resource_without_partial_state(client):
    create_batch(client, "x", [op("a", "rA")])
    create_batch(client, "y", [op("b", "rB")])
    create_batch(client, "outsider", [op("z", "rB")])
    claim(client, "outsider", "z")  # holds rB

    resp = client.post(
        "/rollout-plans", json={"stages": [{"batch_id": "x"}, {"batch_id": "y"}]}
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESOURCE_OCCUPIED"
    # Nothing from the failed plan remains.
    assert client.get("/rollout-plans").json() == []
    held = {r["resource_name"] for r in client.get("/resources").json()}
    assert held == {"rB"}


def test_plan_start_unknown_batch_404(client):
    create_batch(client, "x", [op("a", "rA")])
    resp = client.post(
        "/rollout-plans", json={"stages": [{"batch_id": "x"}, {"batch_id": "ghost"}]}
    )
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "BATCH_NOT_FOUND"
    assert client.get("/resources").json() == []


def test_concurrent_plan_starts_for_same_resource_only_one_wins(tmp_path):
    db = str(tmp_path / "concurrent.db")
    app = create_app(db)
    errors = []
    with TestClient(app) as client:
        create_batch(client, "a1", [op("a", "shared")])
        create_batch(client, "b1", [op("b", "other")])
        create_batch(client, "c1", [op("c", "shared")])

        def start(pid, batches):
            try:
                r = client.post(
                    "/rollout-plans",
                    json={"id": pid, "stages": [{"batch_id": x} for x in batches]},
                )
                errors.append((pid, r.status_code))
            except Exception as exc:  # pragma: no cover - failure visibility
                errors.append((pid, str(exc)))

        t1 = threading.Thread(target=start, args=("p1", ["a1", "b1"]))
        t2 = threading.Thread(target=start, args=("p2", ["c1"]))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

    statuses = dict(errors)
    assert sorted(statuses.values()) == [201, 409]
    winner = next(pid for pid, code in statuses.items() if code == 201)
    plans = client.get("/rollout-plans").json()
    assert len(plans) == 1
    assert plans[0]["id"] == winner
    if winner == "p1":
        expected = {"shared", "other"}
    else:
        expected = {"shared"}
    assert {r["resource_name"] for r in client.get("/resources").json()} == expected


def test_plan_state_survives_restart(tmp_path):
    db = str(tmp_path / "restart.db")
    app = create_app(db)
    with TestClient(app) as client:
        create_batch(client, "b1", [op("a", "rA")])
        start_plan(client, ["b1"])
        succeed_op(client, "b1", "a")

    app2 = create_app(db)
    with TestClient(app2) as client:
        plan = get_plan(client)
        assert plan["stages"][0]["status"] == "AWAITING_HEALTH"
        assert client.get("/resources").json()[0]["resource_name"] == "rA"
        # An outsider still cannot claim the protected resource.
        create_batch(client, "out", [op("z", "rA")])
        resp = client.post("/batches/out/operations/z/claim", json={})
        assert resp.status_code == 409
        assert resp.json()["error"]["code"] == "RESOURCE_OCCUPIED"


# ----------------------------------------------------------------------
# Stage gating during forward execution
# ----------------------------------------------------------------------


def test_only_current_stage_can_claim(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])

    resp = client.post("/batches/b2/operations/c/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "STAGE_NOT_ACTIVE"

    # DAG rules still apply inside the active stage.
    resp = client.post("/batches/b1/operations/b/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "PREREQUISITES_NOT_SUCCEEDED"

    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    plan = get_plan(client)
    assert stage_map(plan)[1] == "AWAITING_HEALTH"

    # No stage may claim while a health conclusion is pending.
    resp = client.post("/batches/b2/operations/c/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "STAGE_NOT_ACTIVE"


def test_outside_batch_cannot_claim_plan_resources(client):
    create_batch(client, "b1", [op("a", "rA")])
    create_batch(client, "outsider", [op("z", "rA")])
    start_plan(client, ["b1"])
    resp = client.post("/batches/outsider/operations/z/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESOURCE_OCCUPIED"


def test_member_batch_cannot_be_completed_or_terminated_directly(client):
    create_batch(client, "b1", [op("a", "rA")])
    start_plan(client, ["b1"])
    succeed_op(client, "b1", "a")

    for path in ("complete", "terminate"):
        resp = client.post(f"/batches/b1/{path}", json={})
        assert resp.status_code == 409
        assert resp.json()["error"]["code"] == "BATCH_GOVERNED_BY_ROLLOUT_PLAN"


def test_dag_and_artifact_rules_still_enforced_inside_plan(client):
    client.post("/artifacts", json={"version_id": "v1"})
    create_batch(client, "b1", [op("a", "rA", artifact="v1")])
    start_plan(client, ["b1"])
    client.post("/artifacts/v1/retire", json={})
    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_RETIRED"
    # The reservation stays in place after the rejected claim.
    assert get_plan(client)["reserved_resources"] == ["rA"]


def test_simulator_waits_at_stage_boundary(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])
    result = client.post("/simulator/batches/b1/run-all", json={}).json()
    plan = get_plan(client)
    assert stage_map(plan)[1] == "AWAITING_HEALTH"
    # Simulator did not touch later stages.
    b2 = client.get("/batches/b2").json()
    assert b2["operations"][0]["forward_status"] == "PENDING"
    assert "blocked" not in result or result["batch"]["id"] == "b1"


# ----------------------------------------------------------------------
# Health conclusions
# ----------------------------------------------------------------------


def test_health_pass_opens_next_stage_and_last_pass_succeeds(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])

    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    resp = client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    plan = resp.json()
    assert stage_map(plan) == {1: "PASSED", 2: "ACTIVE", 3: "PENDING"}

    # A late/duplicate verdict cannot advance anything.
    resp = client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "NO_STAGE_AWAITING_HEALTH"

    succeed_op(client, "b2", "c")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "pass"})
    succeed_op(client, "b3", "d")
    resp = client.post("/rollout-plans/plan-1/health", json={"verdict": "healthy"})
    plan = resp.json()
    assert plan["status"] == "SUCCEEDED"
    assert plan["closed_at"] is not None
    assert client.get("/resources").json() == []
    for batch_id in ("b1", "b2", "b3"):
        assert client.get(f"/batches/{batch_id}").json()["status"] == "COMPLETED"


def test_conflicting_health_verdict_rejected(client):
    create_batch(client, "b1", [op("a", "rA")])
    start_plan(client, ["b1"])
    succeed_op(client, "b1", "a")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    # Plan already succeeded; a late FAIL must not change the result.
    resp = client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})
    assert resp.status_code == 409
    assert get_plan(client)["status"] == "SUCCEEDED"


def test_health_fail_starts_whole_plan_rollback(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])
    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    succeed_op(client, "b2", "c")
    resp = client.post(
        "/rollout-plans/plan-1/health",
        json={"verdict": "FAIL", "reason": "error budget exhausted"},
    )
    plan = resp.json()
    assert plan["status"] == "ROLLING_BACK"
    assert stage_map(plan) == {
        1: "ROLLING_BACK",
        2: "ROLLING_BACK",
        3: "SKIPPED",
    }
    b3 = client.get("/batches/b3").json()
    assert b3["status"] == "ROLLING_BACK"
    assert b3["operations"][0]["forward_status"] == "NOT_EXECUTED"
    assert b3["operations"][0]["disposition_reason"] == "never_claimed"
    # Resources stay protected throughout.
    assert len(client.get("/resources").json()) == 4


# ----------------------------------------------------------------------
# Whole-plan rollback ordering and closure
# ----------------------------------------------------------------------


def test_rollback_disposes_stages_back_to_front_and_closes_clean(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])
    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    succeed_op(client, "b2", "c")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})

    # Earlier stage cannot be handled while b2 is unresolved.
    resp = client.post("/batches/b1/operations/a/compensation-claims", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ROLLOUT_STAGE_ORDER"

    cc = client.post("/batches/b2/operations/c/compensation-claims", json={}).json()
    client.post(
        f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    plan = get_plan(client)
    assert stage_map(plan)[2] == "DISPOSED_CLEAN"
    assert stage_map(plan)[3] == "DISPOSED_CLEAN"
    assert stage_map(plan)[1] == "ROLLING_BACK"

    # b1 has two operations; dispose both (b depends on a, so b first per DAG).
    for name in ("b", "a"):
        cc = client.post(
            f"/batches/b1/operations/{name}/compensation-claims", json={}
        ).json()
        client.post(
            f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
            json={"outcome": "SUCCEEDED"},
        )

    plan = get_plan(client)
    assert plan["status"] == "CLOSED_CLEAN"
    assert plan["closure_kind"] == "CLEAN"
    assert client.get("/resources").json() == []
    for batch_id in ("b1", "b2", "b3"):
        assert client.get(f"/batches/{batch_id}").json()["status"] == "CLOSED_CLEAN"


def test_rollback_after_multiple_passed_stages_reopens_and_disposes_back_to_front(client):
    for batch_id, resource in (("b1", "rA"), ("b2", "rB"), ("b3", "rC")):
        create_batch(client, batch_id, [op("o", resource)])
    start_plan(client, ["b1", "b2", "b3"])

    for batch_id in ("b1", "b2"):
        c = claim(client, batch_id, "o")
        report(client, c["attempt_id"], "SUCCEEDED")
        client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
        # Passed stages stay open and keep their resources reserved.
        assert client.get(f"/batches/{batch_id}").json()["status"] == "ACTIVE"

    c = claim(client, "b3", "o")
    report(client, c["attempt_id"], "SUCCEEDED")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})

    plan = get_plan(client)
    assert stage_map(plan) == {
        1: "ROLLING_BACK",
        2: "ROLLING_BACK",
        3: "ROLLING_BACK",
    }
    assert {r["resource_name"] for r in client.get("/resources").json()} == {
        "rA",
        "rB",
        "rC",
    }
    # Earlier stages cannot be handled while the last one is unresolved.
    for batch_id in ("b1", "b2"):
        resp = client.post(
            f"/batches/{batch_id}/operations/o/compensation-claims", json={}
        )
        assert resp.status_code == 409
        assert resp.json()["error"]["code"] == "ROLLOUT_STAGE_ORDER"

    for batch_id in ("b3", "b2", "b1"):
        cc = client.post(
            f"/batches/{batch_id}/operations/o/compensation-claims", json={}
        ).json()
        client.post(
            f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
            json={"outcome": "SUCCEEDED"},
        )

    plan = get_plan(client)
    assert plan["status"] == "CLOSED_CLEAN"
    assert stage_map(plan) == {
        1: "DISPOSED_CLEAN",
        2: "DISPOSED_CLEAN",
        3: "DISPOSED_CLEAN",
    }
    assert client.get("/resources").json() == []


def test_passed_stage_is_reopened_and_restored_with_original_artifact(client):
    client.post("/artifacts", json={"version_id": "orig"})
    client.post("/artifacts", json={"version_id": "v1", "depends_on": ["orig"]})
    # Seed the resource so its effective/original version is "orig".
    create_batch(client, "seed", [op("s", "rA", artifact="orig", compensatable=False)])
    c = claim(client, "seed", "s")
    report(client, c["attempt_id"], "SUCCEEDED")
    client.post("/batches/seed/complete", json={})

    create_batch(client, "b1", [op("a", "rA", artifact="v1")])
    create_batch(client, "b2", [op("b", "rB")])
    start_plan(client, ["b1", "b2"])
    c = claim(client, "b1", "a")
    report(client, c["attempt_id"], "SUCCEEDED")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    # Both the target and the original version retire while stage 1 is already
    # passed; existing usage rights and rollback protection are unaffected.
    client.post("/artifacts/v1/retire", json={})
    client.post("/artifacts/orig/retire", json={})
    assert client.post("/artifacts/orig/reclaim", json={}).status_code == 409

    c = claim(client, "b2", "b")
    report(client, c["attempt_id"], "SUCCEEDED")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})

    # Dispose b2 then reopen/restore b1 to its (now retired) original.
    cc = client.post("/batches/b2/operations/b/compensation-claims", json={}).json()
    client.post(
        f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    cc = client.post("/batches/b1/operations/a/compensation-claims", json={}).json()
    client.post(
        f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    plan = get_plan(client)
    assert plan["status"] == "CLOSED_CLEAN"
    detail = client.get("/batches/b1").json()
    assert detail["status"] == "CLOSED_CLEAN"
    assert detail["operations"][0]["effective_artifact_version"] == "orig"
    # After restoration the retired target is reclaimable; the original stays
    # protected as the effective version.
    assert client.get("/artifacts/v1/reclaim-blockers").json()["reclaimable"] is True


def test_residual_acceptance_closes_plan_as_residual(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])
    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    succeed_op(client, "b2", "c")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})

    cc = client.post("/batches/b2/operations/c/compensation-claims", json={}).json()
    client.post(
        f"/compensation-attempts/{cc['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    # Stage 1 has two successful ops; the operator accepts residual for both
    # instead of compensating them.
    client.post(
        "/batches/b1/operations/a/accept-residual",
        json={"accepted_by": "incident-commander", "note": "tracked separately"},
    )
    client.post(
        "/batches/b1/operations/b/accept-residual",
        json={"accepted_by": "incident-commander"},
    )
    plan = get_plan(client)
    assert plan["status"] == "CLOSED_RESIDUAL"
    assert plan["closure_kind"] == "RESIDUAL"
    assert any(s["status"] == "DISPOSED_RESIDUAL" for s in plan["stages"])
    assert client.get("/resources").json() == []


def test_not_executed_report_triggers_whole_plan_rollback(client):
    create_batch(client, "b1", [op("a", "rA")])
    create_batch(client, "b2", [op("b", "rB")])
    start_plan(client, ["b1", "b2"])
    c = claim(client, "b1", "a")
    report(client, c["attempt_id"], "NOT_EXECUTED")
    plan = get_plan(client)
    # Both stages have no remaining work, so the back-to-front rollback closes
    # the whole plan cleanly in the same write.
    assert plan["status"] == "CLOSED_CLEAN"
    assert stage_map(plan) == {
        1: "DISPOSED_CLEAN",
        2: "DISPOSED_CLEAN",
    }
    # No new forward claims are ever opened again.
    assert client.post("/batches/b2/operations/b/claim", json={}).status_code == 409
    assert client.get("/resources").json() == []


def test_unknown_result_still_accepted_during_rollback(client):
    create_batch(client, "b1", [op("a", "rA")])
    create_batch(client, "b2", [op("b", "rB")])
    start_plan(client, ["b1", "b2"])
    c = claim(client, "b1", "a")
    report(client, c["attempt_id"], "UNKNOWN")
    client.post("/rollout-plans/plan-1/terminate", json={"reason": "abort"})

    # Unknown is not treated as not-executed: clarification still lands.
    resp = client.post(
        f"/attempts/{c['attempt_id']}/report", json={"outcome": "SUCCEEDED"}
    )
    assert resp.status_code == 200
    plan = get_plan(client)
    assert plan["status"] == "ROLLING_BACK"
    # Replaying the same UNKNOWN report is idempotent and changes nothing.
    resp = client.post(
        f"/attempts/{c['attempt_id']}/report", json={"outcome": "UNKNOWN"}
    )
    assert resp.status_code == 409  # already succeeded; conflicting final report
    # Now accept residual to finish the only open stage.
    client.post("/batches/b1/operations/a/accept-residual", json={})
    assert get_plan(client)["status"] == "CLOSED_RESIDUAL"


def test_plan_termination_is_idempotent_and_blocks_forward_claims(client):
    create_batch(client, "b1", [op("a", "rA")])
    start_plan(client, ["b1"])
    r1 = client.post("/rollout-plans/plan-1/terminate", json={"reason": "stop"})
    r2 = client.post("/rollout-plans/plan-1/terminate", json={"reason": "stop again"})
    assert r1.status_code == r2.status_code == 200
    assert r1.json()["status"] == r2.json()["status"] == "ROLLING_BACK"
    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ROLLOUT_PLAN_FORWARD_CLOSED"


# ----------------------------------------------------------------------
# Reservations and run slots
# ----------------------------------------------------------------------


def test_stage_waiting_releases_run_slot_and_reservation_but_keeps_resources(
    timed_client, clock
):
    timed_client.put(
        "/oncall-groups/g",
        json={
            "max_concurrent_reservations": 5,
            "max_concurrent_runs": 1,
            "duty_windows": [
                {"start": iso(T0), "end": iso(T0 + timedelta(hours=10))}
            ],
        },
    )
    create_batch(timed_client, "b1", [op("a", "rA")], group="g")
    create_batch(timed_client, "b2", [op("b", "rB")], group="g")
    for batch_id in ("b1", "b2"):
        resp = timed_client.post(
            f"/batches/{batch_id}/reservation",
            json={
                "start": iso(T0),
                "end": iso(T0 + timedelta(hours=8)),
                "duration_minutes": 60,
            },
        )
        assert resp.status_code == 201, resp.text

    start_plan(timed_client, ["b1", "b2"])
    c = claim(timed_client, "b1", "a")
    info = timed_client.get("/batches/b1/reservation").json()
    assert info["run_slot"]["active"] is True
    report(timed_client, c["attempt_id"], "SUCCEEDED")

    plan = get_plan(timed_client)
    assert stage_map(plan)[1] == "AWAITING_HEALTH"
    info = timed_client.get("/batches/b1/reservation").json()
    assert info["run_slot"] is None or info["run_slot"]["active"] is False
    assert info["current"]["status"] == "ENDED"
    # Resources remain reserved while waiting.
    assert {r["resource_name"] for r in timed_client.get("/resources").json()} == {
        "rA",
        "rB",
    }

    # Later stage can still rebook before its first real claim.
    resp = timed_client.put(
        "/batches/b2/reservation",
        json={
            "start": iso(T0 + timedelta(minutes=30)),
            "end": iso(T0 + timedelta(hours=8)),
            "duration_minutes": 45,
        },
    )
    assert resp.status_code == 200, resp.text

    timed_client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    clock.advance(minutes=31)
    c = claim(timed_client, "b2", "b")
    report(timed_client, c["attempt_id"], "SUCCEEDED")
    timed_client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    assert get_plan(timed_client)["status"] == "SUCCEEDED"


def test_stage_claims_still_obey_reservation_window(timed_client, clock):
    timed_client.put(
        "/oncall-groups/g",
        json={
            "max_concurrent_reservations": 3,
            "max_concurrent_runs": 1,
            "duty_windows": [
                {"start": iso(T0), "end": iso(T0 + timedelta(hours=10))}
            ],
        },
    )
    create_batch(timed_client, "b1", [op("a", "rA")], group="g")
    start_plan(timed_client, ["b1"])
    # No reservation yet: the normal reservation gate still blocks the claim.
    resp = timed_client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_REQUIRED"

    timed_client.post(
        "/batches/b1/reservation",
        json={
            "start": iso(T0 + timedelta(hours=1)),
            "end": iso(T0 + timedelta(hours=2)),
            "duration_minutes": 30,
        },
    )
    resp = timed_client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_NOT_STARTED"


# ----------------------------------------------------------------------
# Non-plan batches are unaffected
# ----------------------------------------------------------------------


def test_unplanned_batches_continue_to_work_normally(client):
    create_batch(client, "plain", [op("a", "rZ")])
    c = claim(client, "plain", "a")
    report(client, c["attempt_id"], "SUCCEEDED")
    resp = client.post("/batches/plain/complete", json={})
    assert resp.status_code == 200
    assert resp.json()["status"] == "COMPLETED"
    assert client.get("/batches/plain").json()["rollout_plan"] is None


def test_plan_events_are_recorded(client):
    make_three_batches(client)
    start_plan(client, ["b1", "b2", "b3"])
    succeed_op(client, "b1", "a")
    succeed_op(client, "b1", "b")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    events = client.get("/rollout-plans/plan-1/events").json()
    kinds = [e["event_type"] for e in events]
    assert "rollout_plan_started" in kinds
    assert "stage_awaiting_health" in kinds
    assert "stage_health_decided" in kinds
    assert "stage_activated" in kinds


def test_rollout_plan_listing_and_404(client):
    assert client.get("/rollout-plans").json() == []
    resp = client.get("/rollout-plans/missing")
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "ROLLOUT_PLAN_NOT_FOUND"


def test_v1_prefix_exposes_rollout_api(client):
    create_batch(client, "b1", [op("a", "rA")])
    resp = client.post(
        "/api/v1/rollout-plans", json={"stages": [{"batch_id": "b1"}]}
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["rollout_plan_id"]
    assert client.get("/api/v1/rollout-plans").json()[0]["status"] == "ACTIVE"


def test_manual_restore_respects_stage_order_and_closes_clean(client):
    # Non-compensatable operations must be restored manually.
    create_batch(client, "b1", [op("a", "rA", compensatable=False)])
    create_batch(client, "b2", [op("b", "rB", compensatable=False)])
    start_plan(client, ["b1", "b2"])
    succeed_op(client, "b1", "a")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "PASS"})
    succeed_op(client, "b2", "b")
    client.post("/rollout-plans/plan-1/health", json={"verdict": "FAIL"})

    # b1 must wait behind b2.
    resp = client.post("/batches/b1/operations/a/manual-restore", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ROLLOUT_STAGE_ORDER"

    resp = client.post(
        "/batches/b2/operations/b/manual-restore",
        json={"accepted_by": "sre", "note": "verified clean"},
    )
    assert resp.status_code == 200, resp.text
    resp = client.post(
        "/batches/b1/operations/a/manual-restore",
        json={"accepted_by": "sre"},
    )
    assert resp.status_code == 200, resp.text
    plan = get_plan(client)
    assert plan["status"] == "CLOSED_CLEAN"
    assert all(s["status"] == "DISPOSED_CLEAN" for s in plan["stages"])


def test_plan_simulator_runs_happy_path_and_failure_rollback(client):
    for batch_id, resource in (("b1", "rA"), ("b2", "rB"), ("b3", "rC")):
        create_batch(client, batch_id, [op("o", resource)])
    start_plan(client, ["b1", "b2", "b3"])
    body = client.post("/simulator/rollout-plans/plan-1/run", json={}).json()
    assert body["plan"]["status"] == "SUCCEEDED"

    # Failing the second stage health drives the full back-to-front rollback.
    for batch_id, resource in (("x1", "sA"), ("x2", "sB"), ("x3", "sC")):
        create_batch(client, batch_id, [op("o", resource)])
    start_plan(client, ["x1", "x2", "x3"], plan_id="plan-2")
    body = client.post(
        "/simulator/rollout-plans/plan-2/run", json={"plan_health": {"2": "FAIL"}}
    ).json()
    assert body["plan"]["status"] == "CLOSED_CLEAN"
    assert {s["stage_no"]: s["status"] for s in body["plan"]["stages"]} == {
        1: "DISPOSED_CLEAN",
        2: "DISPOSED_CLEAN",
        3: "DISPOSED_CLEAN",
    }


def test_plan_simulator_not_executed_closes_clean(client):
    create_batch(client, "b1", [op("a", "rA")])
    create_batch(client, "b2", [op("b", "rB")])
    start_plan(client, ["b1", "b2"])
    body = client.post(
        "/simulator/rollout-plans/plan-1/run",
        json={"outcomes": {"a": "not_executed"}},
    ).json()
    assert body["plan"]["status"] == "CLOSED_CLEAN"
