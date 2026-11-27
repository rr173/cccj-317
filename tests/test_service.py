from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.main import create_app  # noqa: E402


@pytest.fixture()
def client(tmp_path: Path) -> TestClient:
    app = create_app(str(tmp_path / "release.db"))
    with TestClient(app) as test_client:
        yield test_client


def op(name, resource=None, depends_on=None, compensatable=True):
    return {
        "name": name,
        "resource_name": resource or f"res-{name}",
        "depends_on": depends_on or [],
        "compensatable": compensatable,
    }


def create_batch(client, operations, batch_id="b1"):
    resp = client.post("/batches", json={"id": batch_id, "operations": operations})
    assert resp.status_code == 201, resp.text
    return resp.json()


def claim(client, batch_id, name, attempt_id=None):
    body = {"attempt_id": attempt_id} if attempt_id else {}
    resp = client.post(f"/batches/{batch_id}/operations/{name}/claim", json=body)
    assert resp.status_code in (200, 201), resp.text
    return resp.json()


def report(client, attempt_id, outcome):
    resp = client.post(f"/attempts/{attempt_id}/report", json={"outcome": outcome})
    assert resp.status_code == 200, resp.text
    return resp.json()


def comp_claim(client, batch_id, name):
    resp = client.post(f"/batches/{batch_id}/operations/{name}/compensation-claims", json={})
    assert resp.status_code in (200, 201), resp.text
    return resp.json()


def comp_report(client, attempt_id, outcome):
    resp = client.post(
        f"/compensation-attempts/{attempt_id}/report", json={"outcome": outcome}
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def get_batch(client, batch_id):
    resp = client.get(f"/batches/{batch_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()


def state(batch, name):
    return next(o for o in batch["operations"] if o["name"] == name)


def test_rejects_duplicate_resources_and_cycles(client):
    resp = client.post(
        "/batches",
        json={
            "id": "bad-resource",
            "operations": [op("a", "same"), op("b", "same", depends_on=["a"])],
        },
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "DUPLICATE_RESOURCE_IN_BATCH"

    resp = client.post(
        "/batches",
        json={
            "id": "bad-cycle",
            "operations": [
                op("a", depends_on=["b"]),
                op("b", depends_on=["a"]),
            ],
        },
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "DEPENDENCY_CYCLE"


def test_claim_requires_successful_prerequisite_and_releases_after_full_success(client):
    create_batch(client, [op("a", "rA"), op("b", "rB", ["a"])], "b1")
    create_batch(client, [op("x", "rA")], "b2")

    resp = client.post("/batches/b1/operations/b/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "PREREQUISITES_NOT_SUCCEEDED"

    a_claim = claim(client, "b1", "a")
    # rA is now occupied by b1; b2 cannot claim its operation on it.
    resp = client.post("/batches/b2/operations/x/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESOURCE_OCCUPIED"

    report(client, a_claim["attempt_id"], "SUCCEEDED")
    b_claim = claim(client, "b1", "b")
    report(client, b_claim["attempt_id"], "COMPLETED")
    resp = client.post("/batches/b1/complete", json={})
    assert resp.status_code == 200, resp.text
    final = resp.json()

    assert final["status"] == "COMPLETED"
    assert final["released"] is True

    # Completed batch no longer occupies rA.
    x_claim = claim(client, "b2", "x")
    assert x_claim["resource_name"] == "rA"


def test_unknown_occupies_resource_and_only_same_attempt_can_clarify(client):
    create_batch(client, [op("a", "rA"), op("b", "rB", ["a"])], "b1")
    create_batch(client, [op("x", "rA")], "b2")

    a = claim(client, "b1", "a", attempt_id="att-a-1")
    report(client, a["attempt_id"], "UNKNOWN")

    batch = get_batch(client, "b1")
    assert state(batch, "a")["forward_status"] == "UNKNOWN"
    assert state(batch, "b")["can_claim_forward"] is False

    # No automatic/new attempt is allowed.
    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    resp = client.post(
        "/attempts/att-a-1/report", json={"attempt_id": "other", "outcome": "SUCCEEDED"}
    )
    assert resp.status_code == 400

    # Another batch still cannot use the resource.
    assert client.post("/batches/b2/operations/x/claim", json={}).status_code == 409

    # Subsequent explicit report on the same unique attempt clarifies it.
    clarified = report(client, "att-a-1", "SUCCEEDED")["batch"]
    assert state(clarified, "a")["forward_status"] == "SUCCEEDED"
    claim(client, "b1", "b")


def test_termination_closes_new_claims_but_accepts_existing_report(client):
    create_batch(client, [op("a", "rA"), op("b", "rB", ["a"])], "b1")
    a = claim(client, "b1", "a")

    resp = client.post("/batches/b1/terminate", json={"reason": "stop"})
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert batch["status"] == "ROLLING_BACK"
    assert state(batch, "b")["forward_status"] == "NOT_EXECUTED"
    assert state(batch, "b")["disposition_reason"] == "never_claimed"

    # No new positive claim, even though b is now explicitly not executed.
    assert client.post("/batches/b1/operations/b/claim", json={}).status_code == 409

    # Already claimed operation can still report after termination.
    batch = report(client, a["attempt_id"], "SUCCEEDED")["batch"]
    assert state(batch, "a")["forward_status"] == "SUCCEEDED"
    c = comp_claim(client, "b1", "a")
    final = comp_report(client, c["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert final["status"] == "CLOSED_CLEAN"
    assert final["clean_rollback"] is True
    assert final["released"] is True


def test_rollback_order_failed_branch_and_independent_branch(client):
    create_batch(
        client,
        [
            op("a", "rA"),
            op("b", "rB", ["a"]),
            op("c", "rC", ["b"]),
            op("d", "rD"),
        ],
        "b1",
    )

    a = claim(client, "b1", "a")
    report(client, a["attempt_id"], "SUCCESS")
    b = claim(client, "b1", "b")
    d = claim(client, "b1", "d")
    report(client, b["attempt_id"], "SUCCESS")
    report(client, d["attempt_id"], "SUCCESS")
    c = claim(client, "b1", "c")
    batch = report(client, c["attempt_id"], "NOT_EXECUTED")["batch"]

    assert batch["status"] == "ROLLING_BACK"
    assert state(batch, "c")["forward_status"] == "NOT_EXECUTED"

    # c is not executed, so b can compensate. a still waits for b.
    batch = get_batch(client, "b1")
    assert state(batch, "b")["compensation_eligible"] is True
    assert state(batch, "d")["compensation_eligible"] is True
    assert state(batch, "a")["compensation_eligible"] is False

    bcomp = comp_claim(client, "b1", "b")
    batch = comp_report(client, bcomp["compensation_attempt_id"], "FAILED")["batch"]
    assert state(batch, "b")["compensation_status"] == "FAILED"
    assert state(batch, "a")["compensation_eligible"] is False

    # Independent d is not blocked by b's failed branch.
    dcomp = comp_claim(client, "b1", "d")
    batch = comp_report(client, dcomp["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert state(batch, "d")["compensation_status"] == "SUCCEEDED"

    # Explicit failure can be retried by a new compensation attempt.
    bcomp2 = comp_claim(client, "b1", "b")
    batch = comp_report(client, bcomp2["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert state(batch, "a")["compensation_eligible"] is True

    acomp = comp_claim(client, "b1", "a")
    final = comp_report(client, acomp["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert final["status"] == "CLOSED_CLEAN"
    assert final["clean_rollback"] is True


def test_unknown_compensation_blocks_clean_closure_until_explicit_report(client):
    create_batch(client, [op("a", "rA")], "b1")
    a = claim(client, "b1", "a")
    report(client, a["attempt_id"], "COMPLETED")
    client.post("/batches/b1/terminate", json={})

    c = comp_claim(client, "b1", "a")
    batch = comp_report(client, c["compensation_attempt_id"], "UNKNOWN")["batch"]
    assert state(batch, "a")["compensation_status"] == "UNKNOWN"
    assert batch["status"] == "ROLLING_BACK"
    assert batch["released"] is False

    # No automatic/new compensation attempt after unknown.
    resp = client.post("/batches/b1/operations/a/compensation-claims", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "COMPENSATION_RESULT_UNKNOWN"

    final = comp_report(client, c["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert final["status"] == "CLOSED_CLEAN"


def test_manual_restore_requires_dependents_resolved(client):
    create_batch(
        client,
        [op("b", "rB", compensatable=False), op("c", "rC", ["b"])],
        "b1",
    )
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCESS")
    c = claim(client, "b1", "c")
    report(client, c["attempt_id"], "SUCCESS")
    client.post("/batches/b1/terminate", json={})

    resp = client.post("/batches/b1/operations/b/manual-restore", json={"note": "fixed"})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "DEPENDENTS_NOT_RESOLVED"

    cc = comp_claim(client, "b1", "c")
    comp_report(client, cc["compensation_attempt_id"], "SUCCESS")

    resp = client.post("/batches/b1/operations/b/manual-restore", json={"by": "sre"})
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert state(batch, "b")["manual_restored"] is True
    assert batch["status"] == "CLOSED_CLEAN"
    assert batch["clean_rollback"] is True


def test_accept_residual_includes_prerequisites_and_releases_resource(client):
    create_batch(
        client,
        [
            op("a", "rA", compensatable=True),
            op("b", "rB", ["a"], compensatable=False),
            op("c", "rC", ["b"], compensatable=True),
        ],
        "b1",
    )
    a = claim(client, "b1", "a")
    report(client, a["attempt_id"], "SUCCESS")
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCESS")
    c = claim(client, "b1", "c")
    batch = report(client, c["attempt_id"], "NOT_EXECUTED")["batch"]
    assert batch["status"] == "ROLLING_BACK"

    resp = client.post(
        "/batches/b1/operations/b/accept-residual",
        json={"accepted_by": "incident-owner", "note": "accept physical drift"},
    )
    assert resp.status_code == 200, resp.text
    batch = resp.json()

    assert state(batch, "b")["residual_accepted"] is True
    assert state(batch, "a")["residual_accepted"] is True
    assert state(batch, "c")["forward_status"] == "NOT_EXECUTED"
    assert batch["status"] == "CLOSED_RESIDUAL"
    assert batch["clean_rollback"] is False
    assert batch["has_accepted_residual"] is True
    assert batch["released"] is True

    # Service lock is released; residual remains visible in history.
    resources = client.get("/resources?all=true").json()
    rA = next(r for r in resources if r["resource_name"] == "rA")
    assert rA["occupied"] is False

    create_batch(client, [op("x", "rA")], "b2")
    assert client.post("/batches/b2/operations/x/claim", json={}).status_code == 201


def test_in_flight_claim_blocks_manual_handling(client):
    create_batch(client, [op("b", "rB", compensatable=False), op("c", "rC", ["b"])], "b1")
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCESS")
    claim(client, "b1", "c")  # remains CLAIMED
    client.post("/batches/b1/terminate", json={})

    resp = client.post("/batches/b1/operations/b/manual-restore", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] in {
        "IN_FLIGHT_FORWARD_CLAIM",
        "DEPENDENTS_NOT_RESOLVED",
    }


def test_simulator_happy_path(client):
    create_batch(
        client,
        [op("a", "rA"), op("b", "rB", ["a"]), op("d", "rD")],
        "sim1",
    )
    resp = client.post("/simulator/batches/sim1/run-all", json={})
    assert resp.status_code == 200, resp.text
    batch = resp.json()["batch"]
    assert batch["status"] == "COMPLETED"
    assert batch["released"] is True


def test_terminate_without_claims_closes_cleanly(client):
    create_batch(client, [op("a", "rA"), op("b", "rB", ["a"])], "empty-stop")
    resp = client.post("/batches/empty-stop/terminate", json={})
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert batch["status"] == "CLOSED_CLEAN"
    assert batch["released"] is True
    assert all(o["forward_status"] == "NOT_EXECUTED" for o in batch["operations"])


def test_direct_rollback_result_is_supported(client):
    create_batch(client, [op("a", "rA")], "direct-comp")
    a = claim(client, "direct-comp", "a")
    report(client, a["attempt_id"], "SUCCESS")
    client.post("/batches/direct-comp/terminate", json={})

    resp = client.post(
        "/batches/direct-comp/operations/a/rollback-result",
        json={"attempt_id": "direct-comp-result-1", "status": "compensated"},
    )
    assert resp.status_code == 200, resp.text
    batch = resp.json()["batch"]
    assert state(batch, "a")["compensation_status"] == "SUCCEEDED"
    assert batch["status"] == "CLOSED_CLEAN"


def test_partial_residual_can_still_be_propagated_to_prerequisite(client):
    create_batch(
        client,
        [op("a", "rA"), op("b", "rB", ["a"], compensatable=False)],
        "partial-res",
    )
    a = claim(client, "partial-res", "a")
    report(client, a["attempt_id"], "SUCCESS")
    b = claim(client, "partial-res", "b")
    report(client, b["attempt_id"], "SUCCESS")
    client.post("/batches/partial-res/terminate", json={})

    resp = client.post(
        "/batches/partial-res/operations/b/accept-residual",
        json={"include_prerequisites": False},
    )
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert state(batch, "b")["residual_accepted"] is True
    assert state(batch, "a")["residual_accepted"] is False
    assert batch["status"] == "ROLLING_BACK"

    resp = client.post("/batches/partial-res/operations/a/accept-residual", json={})
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert state(batch, "a")["residual_accepted"] is True
    assert batch["status"] == "CLOSED_RESIDUAL"
