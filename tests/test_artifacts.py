"""Artifact registration, retirement and simulated reclamation."""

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

    def set(self, value: datetime) -> None:
        self.value = value

    def advance(self, **kwargs) -> None:
        self.value = self.value + timedelta(**kwargs)


@pytest.fixture()
def clock() -> Clock:
    return Clock()


@pytest.fixture()
def client(tmp_path: Path, clock: Clock) -> TestClient:
    app = create_app(str(tmp_path / "release.db"), clock=clock)
    with TestClient(app) as test_client:
        yield test_client


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------


def register(client, version_id, depends_on=None, expect=201):
    body = {"version_id": version_id}
    if depends_on:
        body["depends_on"] = depends_on
    resp = client.post("/artifacts", json=body)
    assert resp.status_code == expect, resp.text
    return resp.json()


def retire(client, version_id, expect=200):
    resp = client.post(f"/artifacts/{version_id}/retire", json={"acted_by": "release"})
    assert resp.status_code == expect, resp.text
    return resp.json()


def reclaim(client, version_id, expect=200):
    resp = client.post(f"/artifacts/{version_id}/reclaim", json={"acted_by": "gc"})
    assert resp.status_code == expect, resp.text
    return resp.json()


def artifact(client, version_id):
    resp = client.get(f"/artifacts/{version_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()


def blockers(client, version_id):
    resp = client.get(f"/artifacts/{version_id}/reclaim-blockers")
    assert resp.status_code == 200, resp.text
    return resp.json()


def op(name, resource=None, depends_on=None, compensatable=True, artifact=None):
    body = {
        "name": name,
        "resource_name": resource or f"res-{name}",
        "depends_on": depends_on or [],
        "compensatable": compensatable,
    }
    if artifact is not None:
        body["artifact_version"] = artifact
    return body


def create_batch(client, operations, batch_id="b1", group=None, expect=201):
    body = {"id": batch_id, "operations": operations}
    if group:
        body["oncall_group"] = group
    resp = client.post("/batches", json=body)
    assert resp.status_code == expect, resp.text
    return resp.json()


def claim(client, batch_id, name, expect=(200, 201), attempt_id=None):
    body = {"attempt_id": attempt_id} if attempt_id else {}
    resp = client.post(f"/batches/{batch_id}/operations/{name}/claim", json=body)
    assert resp.status_code in (expect if isinstance(expect, tuple) else (expect,)), resp.text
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


def blocker_reasons(payload):
    return {item["reason"] for item in payload["blockers"]}


# ----------------------------------------------------------------------
# Registration
# ----------------------------------------------------------------------


def test_register_and_view_artifact_with_frozen_dependencies(client):
    base = register(client, "app-1.0")
    assert base["version_id"] == "app-1.0"
    assert base["installable"] is True
    assert base["retired"] is False

    child = register(client, "app-1.1", depends_on=["app-1.0"])
    assert child["dependencies"] == ["app-1.0"]
    assert artifact(client, "app-1.0")["dependents"] == ["app-1.1"]

    listed = client.get("/artifacts").json()
    assert {a["version_id"] for a in listed} == {"app-1.0", "app-1.1"}


def test_version_ids_are_not_reusable(client):
    register(client, "v1")
    resp = client.post("/artifacts", json={"version_id": "v1"})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_ALREADY_REGISTERED"

    retire(client, "v1")
    reclaim(client, "v1")
    # Even after simulated reclamation the id is never reusable.
    resp = client.post("/artifacts", json={"version_id": "v1"})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_ALREADY_REGISTERED"


def test_new_version_may_only_depend_on_registered_unretired_versions(client):
    resp = client.post(
        "/artifacts", json={"version_id": "v9", "depends_on": ["ghost"]}
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "ARTIFACT_DEPENDENCY_NOT_REGISTERED"

    register(client, "old")
    retire(client, "old")
    resp = client.post(
        "/artifacts", json={"version_id": "new", "depends_on": ["old"]}
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_DEPENDENCY_RETIRED"


def test_dependencies_are_frozen_after_registration(client):
    register(client, "a")
    register(client, "b", depends_on=["a"])
    # There is no API to mutate dependencies; re-registering must fail instead.
    resp = client.post("/artifacts", json={"version_id": "b", "depends_on": []})
    assert resp.status_code == 409
    assert artifact(client, "b")["dependencies"] == ["a"]


def test_self_dependency_is_rejected(client):
    resp = client.post(
        "/artifacts", json={"version_id": "loop", "depends_on": ["loop"]}
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "SELF_DEPENDENCY"


# ----------------------------------------------------------------------
# Retirement blocks new installs but never revokes existing usage
# ----------------------------------------------------------------------


def test_retired_version_is_blocked_for_new_installs(client):
    register(client, "v1")
    retire(client, "v1")
    resp = client.post(
        "/batches",
        json={"id": "b1", "operations": [op("deploy", "web", artifact="v1")]},
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_RETIRED"


def test_batch_pinned_before_retirement_can_no_longer_claim(client):
    register(client, "v1")
    create_batch(client, [op("deploy", "web", artifact="v1")], "b1")
    retire(client, "v1")

    resp = client.post("/batches/b1/operations/deploy/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_RETIRED"

    batch = get_batch(client, "b1")
    assert state(batch, "deploy")["can_claim_forward"] is False
    assert state(batch, "deploy")["claim_blockers"][0]["reason"] == "retired"


def test_retirement_also_blocks_indirect_dependency(client):
    register(client, "base")
    register(client, "lib", depends_on=["base"])
    create_batch(client, [op("deploy", "web", artifact="lib")], "b1")
    retire(client, "base")

    resp = client.post("/batches/b1/operations/deploy/claim", json={})
    assert resp.status_code == 409
    details = resp.json()["error"]["details"]
    assert details["blockers"][0]["version_id"] == "base"
    assert details["blockers"][0]["indirect"] is True


def test_previously_claimed_install_can_still_report_and_rollback(client):
    register(client, "v1")
    register(client, "v0")
    create_batch(client, [op("deploy", "web", artifact="v1")], "b1")
    claimed = claim(client, "b1", "deploy")
    assert claimed["artifact_usage"]["target_version_id"] == "v1"

    retire(client, "v1")
    # The existing attempt keeps its usage right: reporting still works.
    batch = report(client, claimed["attempt_id"], "SUCCEEDED")["batch"]
    assert state(batch, "deploy")["forward_status"] == "SUCCEEDED"

    # Rollback must also keep working after retirement.
    client.post("/batches/b1/terminate", json={})
    comp = comp_claim(client, "b1", "deploy")
    final = comp_report(client, comp["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert final["status"] == "CLOSED_CLEAN"


def test_unpinned_operations_do_not_touch_artifacts(client):
    create_batch(client, [op("plain", "web")], "b1")
    claimed = claim(client, "b1", "plain")
    assert "artifact_usage" not in claimed
    assert get_batch(client, "b1")["artifacts"]["operations"] == []


# ----------------------------------------------------------------------
# Effective versions & protection
# ----------------------------------------------------------------------


def test_original_comes_from_last_confirmed_effective_version(client):
    register(client, "v0")
    register(client, "v1")
    register(client, "v2")

    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    assert a["artifact_usage"]["original_version_id"] is None
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    # v1 is now effective on web even though b0 has ended.
    assert get_batch(client, "b0")["artifacts"]["effective_by_resource"]["web"] == "v1"
    block = blockers(client, "v1")
    assert block["protected"] is True
    assert "effective_version" in blocker_reasons(block)

    create_batch(client, [op("b", "web", artifact="v2")], "b1")
    b = claim(client, "b1", "b")
    assert b["artifact_usage"]["original_version_id"] == "v1"

    # Both the in-flight target and the original are protected.
    assert any(
        item["reason"] == "claim_in_flight" and item["role"] == "target"
        for item in blockers(client, "v2")["blockers"]
    )
    assert any(
        item["reason"] == "claim_in_flight" and item["role"] == "original"
        for item in blockers(client, "v1")["blockers"]
    )


def test_success_keeps_target_and_rollback_source_until_batch_ends(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(client, [op("b", "web", artifact="v2")], "b1")
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCEEDED")
    # Retiring after the claim keeps the already-taken usage right but blocks
    # any further install of these versions.
    retire(client, "v1")
    retire(client, "v2")

    # Batch still running: the original is a rollback source, the target is
    # effective and both stay protected.
    assert "rollback_source" in blocker_reasons(blockers(client, "v1"))
    assert "effective_version" in blocker_reasons(blockers(client, "v2"))

    client.post("/batches/b1/complete", json={})
    # The target is now the effective version and remains protected forever
    # until a later operation replaces it.
    assert "effective_version" in blocker_reasons(blockers(client, "v2"))
    # The old original is no longer protected and may be reclaimed.
    assert blockers(client, "v1")["reclaimable"] is True
    assert reclaim(client, "v1")["reclaimed"] is True


def test_clean_compensation_keeps_only_the_original(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(client, [op("b", "web", artifact="v2")], "b1")
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCEEDED")
    client.post("/batches/b1/terminate", json={})
    comp = comp_claim(client, "b1", "b")
    final = comp_report(client, comp["compensation_attempt_id"], "SUCCEEDED")["batch"]
    assert final["status"] == "CLOSED_CLEAN"
    assert final["artifacts"]["effective_by_resource"]["web"] == "v1"

    retire(client, "v2")
    assert blockers(client, "v2")["reclaimable"] is True  # target no longer used
    # v1 is effective again, so it stays protected.
    assert "effective_version" in blocker_reasons(blockers(client, "v1"))


def test_manual_restore_keeps_only_the_original(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(
        client, [op("b", "web", artifact="v2", compensatable=False)], "b1"
    )
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCEEDED")
    client.post("/batches/b1/terminate", json={})
    resp = client.post("/batches/b1/operations/b/manual-restore", json={"by": "sre"})
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert batch["status"] == "CLOSED_CLEAN"
    assert batch["artifacts"]["effective_by_resource"]["web"] == "v1"


def test_not_executed_keeps_only_the_original(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(client, [op("b", "web", artifact="v2")], "b1")
    b = claim(client, "b1", "b")
    batch = report(client, b["attempt_id"], "NOT_EXECUTED")["batch"]
    assert batch["status"] == "CLOSED_CLEAN"
    assert batch["artifacts"]["effective_by_resource"]["web"] == "v1"

    retire(client, "v2")
    assert blockers(client, "v2")["reclaimable"] is True


def test_unknown_and_failed_compensation_keep_target_protected(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(client, [op("b", "web", artifact="v2")], "b1")
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "UNKNOWN")
    # Unknown outcome: target and original both stay protected.
    assert "claim_in_flight" in blocker_reasons(blockers(client, "v2"))
    assert "claim_in_flight" in blocker_reasons(blockers(client, "v1"))

    report(client, b["attempt_id"], "SUCCEEDED")
    client.post("/batches/b1/terminate", json={})
    comp = comp_claim(client, "b1", "b")
    batch = comp_report(client, comp["compensation_attempt_id"], "FAILED")["batch"]
    assert batch["status"] == "ROLLING_BACK"
    assert "rollback_source" in blocker_reasons(blockers(client, "v1"))
    assert "effective_version" in blocker_reasons(blockers(client, "v2"))

    comp2 = comp_claim(client, "b1", "b")
    comp_report(client, comp2["compensation_attempt_id"], "UNKNOWN")
    assert batch["status"] == "ROLLING_BACK"
    # Failed then unknown: still protected, no premature release.
    assert "rollback_source" in blocker_reasons(blockers(client, "v1"))


def test_residual_acceptance_keeps_target_and_drops_original(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b0")
    a = claim(client, "b0", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b0/complete", json={})

    create_batch(
        client, [op("b", "web", artifact="v2", compensatable=False)], "b1"
    )
    b = claim(client, "b1", "b")
    report(client, b["attempt_id"], "SUCCEEDED")
    client.post("/batches/b1/terminate", json={})
    resp = client.post(
        "/batches/b1/operations/b/accept-residual",
        json={"accepted_by": "incident-owner"},
    )
    assert resp.status_code == 200, resp.text
    batch = resp.json()
    assert batch["status"] == "CLOSED_RESIDUAL"
    # Targeted install is confirmed to remain in effect.
    assert batch["artifacts"]["effective_by_resource"]["web"] == "v2"

    retire(client, "v1")
    retire(client, "v2")
    assert "effective_version" in blocker_reasons(blockers(client, "v2"))
    assert blockers(client, "v1")["reclaimable"] is True


def test_pending_operation_does_not_retain_the_artifact(client):
    register(client, "v1")
    create_batch(client, [op("deploy", "web", artifact="v1")], "b1")
    retire(client, "v1")
    block = blockers(client, "v1")
    # Creating (and reserving) a batch never takes a usage right, so an
    # unclaimed operation does not block reclamation on its own.
    assert block["blockers"] == []
    assert block["reclaimable"] is True
    reclaimed = reclaim(client, "v1")
    assert reclaimed["reclaimed"] is True

    # The pending release still shows up as a claim blocker, and the late
    # claim is refused rather than installing a reclaimed version.
    batch = get_batch(client, "b1")
    assert state(batch, "deploy")["claim_blockers"][0]["reason"] == "reclaimed"
    resp = client.post("/batches/b1/operations/deploy/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_RETIRED"


def test_protection_extends_to_indirect_dependencies(client):
    register(client, "base")
    register(client, "lib", depends_on=["base"])
    register(client, "app", depends_on=["lib"])
    create_batch(client, [op("deploy", "web", artifact="app")], "b1")
    c = claim(client, "b1", "deploy")
    report(client, c["attempt_id"], "SUCCEEDED")
    retire(client, "base")

    block = blockers(client, "base")
    assert block["protected"] is True
    assert "indirect_dependency" in blocker_reasons(block)
    resp = client.post("/artifacts/base/reclaim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_PROTECTED"


def test_reclaim_requires_retirement_and_records_simulation(client):
    register(client, "v1")
    resp = client.post("/artifacts/v1/reclaim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_NOT_RETIRED"

    retire(client, "v1")
    body = reclaim(client, "v1")
    assert body["reclaimed"] is True
    assert body["reclamation_id"].startswith("recl_")
    assert body["reclamation_records"] == 1

    # Reclaim retry is idempotent: no second record.
    again = reclaim(client, "v1")
    assert again["already_reclaimed"] is True
    assert artifact(client, "v1")["reclamation_records"] == 1


def test_reclaim_reports_every_blocking_release_and_resource(client):
    register(client, "v1")
    create_batch(client, [op("a", "web", artifact="v1")], "b1")
    create_batch(client, [op("b", "api", artifact="v1")], "b2")
    claim(client, "b1", "a")
    claim(client, "b2", "b")
    retire(client, "v1")

    resp = client.post("/artifacts/v1/reclaim", json={})
    assert resp.status_code == 409
    details = resp.json()["error"]["details"]
    assert set(details["protected_releases"]) == {"b1", "b2"}
    assert set(details["protected_resources"]) == {"web", "api"}

    fetch = blockers(client, "v1")
    assert {item["batch_id"] for item in fetch["blockers"]} == {"b1", "b2"}
    assert all(item["reason"] == "claim_in_flight" for item in fetch["blockers"])


def test_list_filters_by_retired_and_reclaimed(client):
    register(client, "a")
    register(client, "b")
    retire(client, "b")
    retire(client, "a")
    reclaim(client, "a")
    assert {x["version_id"] for x in client.get("/artifacts?retired=true").json()} == {
        "a",
        "b",
    }
    assert {x["version_id"] for x in client.get("/artifacts?reclaimed=true").json()} == {
        "a"
    }


# ----------------------------------------------------------------------
# Idempotency, restart safety, and claim/retire races
# ----------------------------------------------------------------------


def test_replayed_claim_does_not_reacquire_usage_or_unlock_protection(client):
    register(client, "v1")
    register(client, "v2")
    create_batch(client, [op("a", "web", artifact="v1")], "b1")
    first = claim(client, "b1", "a", attempt_id="att-1")
    assert first["artifact_usage"]["target_version_id"] == "v1"

    replay = claim(client, "b1", "a", attempt_id="att-1")
    assert replay["idempotent_replay"] is True
    assert "artifact_usage" not in replay

    # A replayed explicit report must not remove protection either.
    report(client, "att-1", "SUCCEEDED")
    report(client, "att-1", "SUCCEEDED")
    retire(client, "v1")
    retire(client, "v2")
    assert "effective_version" in blocker_reasons(blockers(client, "v1"))


def test_protection_survives_restart(tmp_path, clock):
    db_path = str(tmp_path / "restart.db")
    app = create_app(db_path, clock=clock)
    with TestClient(app) as c:
        register(c, "v1")
        create_batch(c, [op("a", "web", artifact="v1")], "b1")
        claimed = claim(c, "b1", "a")
        report(c, claimed["attempt_id"], "SUCCEEDED")
        retire(c, "v1")

    # A brand-new app/service instance reads the same state.
    app2 = create_app(db_path, clock=clock)
    with TestClient(app2) as c2:
        assert "effective_version" in blocker_reasons(blockers(c2, "v1"))
        resp = c2.post("/artifacts/v1/reclaim", json={})
        assert resp.status_code == 409


def test_concurrent_claim_and_retire_never_both_succeed(tmp_path, clock):
    db_path = str(tmp_path / "race.db")
    app = create_app(db_path, clock=clock)
    with TestClient(app) as c:
        register(c, "v1")
        create_batch(c, [op("a", "web", artifact="v1")], "b1")

    from app.models import ClaimRequest
    from app.service import ApiError, ReleaseService

    outcome: dict[str, str] = {}
    lock = threading.Lock()

    def do_claim():
        service = ReleaseService(db_path, clock=clock)
        try:
            service.claim_forward("b1", "a", ClaimRequest(executor_ref="racer"))
            with lock:
                outcome["claim"] = "ok"
        except ApiError as exc:
            with lock:
                outcome["claim"] = exc.code

    def do_retire():
        service = ReleaseService(db_path, clock=clock)
        service.retire_artifact("v1")
        with lock:
            outcome["retire"] = "ok"

    threads = [threading.Thread(target=do_claim), threading.Thread(target=do_retire)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert outcome["retire"] == "ok"
    # Either the claim won first (and kept its right) or it was refused because
    # retirement committed first.  Both may never be "granted a conflicting
    # permission": a refused claim leaves no usage record behind.
    with TestClient(create_app(db_path, clock=clock)) as c:
        batch = get_batch(c, "b1")
        op_state = state(batch, "a")
        if outcome["claim"] == "ok":
            assert op_state["forward_status"] == "CLAIMED"
            assert "claim_in_flight" in blocker_reasons(blockers(c, "v1"))
        else:
            assert outcome["claim"] == "ARTIFACT_RETIRED"
            assert op_state["forward_status"] == "PENDING"
            assert op_state["latest_attempt"] is None


def test_reserved_batch_still_needs_artifact_usage_only_at_claim(client, clock):
    register(client, "v1")
    client.put(
        "/oncall-groups/g",
        json={
            "max_concurrent_reservations": 2,
            "max_concurrent_runs": 1,
            "duty_windows": [
                {"start": iso(T0), "end": iso(T0 + timedelta(hours=8))}
            ],
        },
    )
    create_batch(client, [op("a", "web", artifact="v1")], "b1", group="g")
    resp = client.post(
        "/batches/b1/reservation",
        json={
            "start": iso(T0),
            "end": iso(T0 + timedelta(hours=2)),
            "duration_minutes": 30,
        },
    )
    assert resp.status_code == 201, resp.text
    # Booking and reservation do not take an artifact usage right: retiring and
    # even reclaiming are still possible, and only the later claim is refused.
    retire(client, "v1")
    assert get_batch(client, "b1")["artifacts"]["operations"][0][
        "target_version_id"
    ] == "v1"
    reclaim(client, "v1")

    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "ARTIFACT_RETIRED"


def test_simulator_reports_artifact_block_without_failing(client):
    register(client, "v1")
    create_batch(client, [op("a", "web", artifact="v1")], "sim")
    retire(client, "v1")
    result = client.post("/simulator/batches/sim/run-all", json={}).json()
    assert result["batch"]["status"] == "ACTIVE"
    assert result["blocked"]["code"] == "ARTIFACT_RETIRED"
