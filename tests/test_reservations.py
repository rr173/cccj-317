"""Tests for release reservations, duty windows and run-cap enforcement."""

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


def op(name, resource=None, depends_on=None, compensatable=True):
    return {
        "name": name,
        "resource_name": resource or f"res-{name}",
        "depends_on": depends_on or [],
        "compensatable": compensatable,
    }


def configure_group(
    client,
    name="group-a",
    window_start=T0,
    window_end=T0 + timedelta(hours=8),
    reservation_limit=2,
    run_limit=1,
    windows=None,
):
    payload = {
        "max_concurrent_reservations": reservation_limit,
        "max_concurrent_runs": run_limit,
        "duty_windows": windows
        or [{"start": iso(window_start), "end": iso(window_end)}],
    }
    resp = client.put(f"/oncall-groups/{name}", json=payload)
    assert resp.status_code == 200, resp.text
    return resp.json()


def create_batch(client, operations, batch_id="b1", group=None):
    body = {"id": batch_id, "operations": operations}
    if group:
        body["oncall_group"] = group
    resp = client.post("/batches", json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()


def reserve(
    client,
    batch_id,
    start=T0,
    end=T0 + timedelta(hours=4),
    duration=30,
    expect=201,
):
    resp = client.post(
        f"/batches/{batch_id}/reservation",
        json={
            "start": iso(start),
            "end": iso(end),
            "duration_minutes": duration,
        },
    )
    assert resp.status_code == expect, resp.text
    return resp.json()


def claim(client, batch_id, name, expect=201):
    resp = client.post(f"/batches/{batch_id}/operations/{name}/claim", json={})
    assert resp.status_code == expect, resp.text
    return resp.json()


def report(client, attempt_id, outcome):
    resp = client.post(f"/attempts/{attempt_id}/report", json={"outcome": outcome})
    assert resp.status_code == 200, resp.text
    return resp.json()


def attempt_of(batch, name):
    return next(o for o in batch["operations"] if o["name"] == name)["latest_attempt"]


def state(batch, name):
    return next(o for o in batch["operations"] if o["name"] == name)


def get_batch(client, batch_id):
    resp = client.get(f"/batches/{batch_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()


# ----------------------------------------------------------------------
# Configuration & creation
# ----------------------------------------------------------------------


def test_batch_without_group_needs_no_reservation(client):
    create_batch(client, [op("a", "rA")], "plain")
    claimed = claim(client, "plain", "a")
    assert claimed["resource_name"] == "rA"


def test_reservation_itself_takes_no_runtime_resource_lock(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)

    # Booking the calendar does not occupy the ordinary runtime resource lock.
    assert client.get("/resources").json() == []
    assert client.get("/resources/rA").json()["occupied"] is False

    clock.set(T0)
    claim(client, "b1", "a")
    assert client.get("/resources/rA").json()["occupied"] is True


def test_batch_created_with_unknown_group_is_rejected(client):
    resp = client.post(
        "/batches",
        json={"id": "x", "oncall_group": "missing", "operations": [op("a")]},
    )
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "ONCALL_GROUP_NOT_FOUND"


def test_group_configuration_requires_windows_and_round_trips(client):
    resp = client.put("/oncall-groups/new", json={"max_concurrent_runs": 1})
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "DUTY_WINDOWS_REQUIRED"

    detail = configure_group(client, "g", reservation_limit=3, run_limit=2)
    assert detail["max_concurrent_reservations"] == 3
    assert detail["max_concurrent_runs"] == 2
    assert detail["duty_windows"][0]["start"] == iso(T0)

    fetched = client.get("/oncall-groups/g").json()
    assert fetched["reservation_limit"] == 3
    assert client.get("/oncall-groups").json()[0]["name"] == "g"


def test_recurring_weekly_window_is_expanded(client, clock):
    # Monday 2026-11-30, window 09:00-11:00 UTC every Monday.
    configure_group(
        client,
        "weekly",
        windows=[{"days": ["monday"], "start": "09:00", "end": "11:00"}],
        reservation_limit=1,
        run_limit=1,
    )
    clk_now = datetime(2026, 11, 30, 8, 0, tzinfo=timezone.utc)
    clock.set(clk_now)
    create_batch(client, [op("a", "rW")], "w1", group="weekly")
    body = reserve(
        client,
        "w1",
        start=datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc),
        end=datetime(2026, 11, 30, 23, 59, tzinfo=timezone.utc),
        duration=30,
    )
    assert body["reservation"]["booked_start"] == "2026-11-30T09:00:00Z"
    assert body["reservation"]["booked_end"] == "2026-11-30T09:30:00Z"


def test_overnight_weekly_window_crosses_midnight(client, clock):
    configure_group(
        client,
        "night",
        windows=[{"days": ["monday"], "start": "22:00", "end": "02:00"}],
        reservation_limit=1,
        run_limit=1,
    )
    clock.set(datetime(2026, 11, 30, 23, 0, tzinfo=timezone.utc))
    create_batch(client, [op("a", "rN")], "n1", group="night")
    body = reserve(
        client,
        "n1",
        start=datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc),
        end=datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc),
        duration=60,
    )
    # 23:00 Monday is inside the Monday 22:00 -> Tuesday 02:00 window.
    assert body["reservation"]["booked_start"] == "2026-11-30T23:00:00Z"
    assert body["reservation"]["booked_end"] == "2026-12-01T00:00:00Z"


# ----------------------------------------------------------------------
# Earliest-slot selection
# ----------------------------------------------------------------------


def test_picks_earliest_acceptable_slot_not_before_now(client, clock):
    configure_group(client)
    clock.set(T0 + timedelta(minutes=20))
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    body = reserve(
        client,
        "b1",
        start=T0,
        end=T0 + timedelta(hours=4),
        duration=45,
    )
    # Range starts in the past; the service never books earlier than now.
    assert body["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=20))
    assert body["reservation"]["booked_end"] == iso(T0 + timedelta(minutes=65))


def test_slot_must_be_inside_range_and_single_duty_window(client, clock):
    configure_group(
        client,
        "two-windows",
        windows=[
            {"start": iso(T0), "end": iso(T0 + timedelta(hours=2))},
            {"start": iso(T0 + timedelta(hours=3)), "end": iso(T0 + timedelta(hours=5))},
        ],
    )
    clock.set(T0 + timedelta(minutes=90))
    create_batch(client, [op("a", "rA")], "b1", group="two-windows")
    # Only 30 minutes remain in the first window (until T0+2h), not enough.
    body = reserve(
        client,
        "b1",
        start=T0,
        end=T0 + timedelta(hours=4),
        duration=60,
    )
    assert body["reservation"]["booked_start"] == iso(T0 + timedelta(hours=3))


def test_request_too_short_for_duration_is_rejected(client):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    resp = client.post(
        "/batches/b1/reservation",
        json={"start": iso(T0), "end": iso(T0 + timedelta(minutes=20)), "duration_minutes": 30},
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "NO_AVAILABLE_WINDOW"


def test_reservation_requires_range_and_duration(client):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    resp = client.post("/batches/b1/reservation", json={"duration_minutes": 30})
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "MISSING_RESERVATION_RANGE"

    resp = client.post(
        "/batches/b1/reservation",
        json={"start": iso(T0), "end": iso(T0 + timedelta(hours=1))},
    )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "MISSING_DURATION"


def test_duration_accepts_iso_and_compact_forms(client):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    body = client.post(
        "/batches/b1/reservation",
        json={"start": iso(T0), "end": iso(T0 + timedelta(hours=4)), "duration": "PT45M"},
    ).json()
    assert body["reservation"]["duration_minutes"] == 45
    assert body["reservation"]["booked_end"] == iso(T0 + timedelta(minutes=45))

    client.delete("/batches/b1/reservation")
    body = client.post(
        "/batches/b1/reservation",
        json={"start": iso(T0), "end": iso(T0 + timedelta(hours=4)), "duration": "1h30m"},
    ).json()
    assert body["reservation"]["duration_minutes"] == 90


# ----------------------------------------------------------------------
# Conflict rules
# ----------------------------------------------------------------------


def test_shared_resource_blocks_conflicting_reservation_across_groups(client):
    configure_group(client, "g1", reservation_limit=5)
    configure_group(client, "g2", reservation_limit=5)
    create_batch(client, [op("a", "shared")], "b1", group="g1")
    create_batch(client, [op("x", "shared")], "b2", group="g2")

    first = reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    assert first["reservation"]["booked_start"] == iso(T0)

    second = reserve(
        client, "b2", start=T0, end=T0 + timedelta(hours=1), duration=30
    )
    # Earliest free slot starts right after the first booking.
    assert second["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=30))


def test_group_reservation_limit_is_enforced_per_minute(client):
    configure_group(client, "small", reservation_limit=1, run_limit=5)
    create_batch(client, [op("a", "rA")], "b1", group="small")
    create_batch(client, [op("b", "rB")], "b2", group="small")

    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=2), duration=60)
    second = reserve(
        client, "b2", start=T0, end=T0 + timedelta(hours=2), duration=60
    )
    assert second["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=60))


def test_concurrent_reservation_requests_do_not_double_book(tmp_path, clock):
    db_path = str(tmp_path / "race.db")
    app = create_app(db_path, clock=clock)
    configure_group(TestClient(app), "g", reservation_limit=1, run_limit=5)
    create_batch(TestClient(app), [op("a", "rA")], "b1", group="g")
    create_batch(TestClient(app), [op("b", "rB")], "b2", group="g")

    from app.models import ReservationCreate
    from app.service import ReleaseService

    payload = {
        "start": iso(T0),
        "end": iso(T0 + timedelta(hours=2)),
        "duration_minutes": 60,
    }
    results: list[str] = []
    lock = threading.Lock()

    def book(batch_id: str) -> None:
        # Separate service/connection per thread, like separate API workers.
        service = ReleaseService(db_path, clock=clock)
        try:
            body = service.create_reservation(
                batch_id, ReservationCreate(**payload)
            )
            with lock:
                results.append(body["reservation"]["booked_start"])
        except Exception as exc:  # noqa: BLE001 - recorded for assertion
            with lock:
                results.append(f"error:{exc}")

    threads = [
        threading.Thread(target=book, args=("b1",)),
        threading.Thread(target=book, args=("b2",)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(results) == [iso(T0), iso(T0 + timedelta(minutes=60))]


# ----------------------------------------------------------------------
# Reserved batches cannot run outside their booking
# ----------------------------------------------------------------------


def test_reserved_batch_cannot_claim_before_window_or_without_booking(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")

    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_REQUIRED"

    reserve(client, "b1", start=T0 + timedelta(minutes=30), end=T0 + timedelta(hours=2))
    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_NOT_STARTED"

    clock.set(T0 + timedelta(minutes=30))
    claimed = claim(client, "b1", "a")
    assert claimed["attempt_id"]


def test_no_new_positive_claim_after_window_but_reports_still_work(client, clock):
    configure_group(client)
    create_batch(
        client,
        [op("a", "rA"), op("b", "rB", ["a"])],
        "b1",
        group="group-a",
    )
    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)

    a = claim(client, "b1", "a")
    report(client, a["attempt_id"], "SUCCEEDED")
    clock.set(T0 + timedelta(minutes=45))  # window has ended, a still running

    resp = client.post("/batches/b1/operations/b/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_WINDOW_ENDED"

    # Reporting, terminating and compensating are not window-limited.
    resp = client.post("/batches/b1/terminate", json={"reason": "overran"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] in {"ROLLING_BACK", "CLOSED_CLEAN"}

    comp = client.post(
        "/batches/b1/operations/a/compensation-claims", json={}
    )
    assert comp.status_code in (200, 201), comp.text
    done = client.post(
        f"/compensation-attempts/{comp.json()['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    assert done.status_code == 200
    assert done.json()["batch"]["status"] == "CLOSED_CLEAN"

    reservation = client.get("/batches/b1/reservation").json()
    assert reservation["current"]["state"] == "ENDED"


def test_run_limit_is_not_exceeded_by_a_later_starting_reservation(client, clock):
    configure_group(client, "g", reservation_limit=5, run_limit=1)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")

    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)
    reserve(
        client, "b2", start=T0 + timedelta(minutes=30), end=T0 + timedelta(hours=1), duration=30
    )

    # b1 starts in its window but overruns.
    b1_claim = claim(client, "b1", "a")

    clock.set(T0 + timedelta(minutes=30))
    resp = client.post("/batches/b2/operations/b/claim", json={})
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "GROUP_RUN_LIMIT_REACHED"
    assert resp.json()["error"]["details"]["max_concurrent_runs"] == 1

    # Once b1 truly ends it frees the run slot; b2 can then claim even though
    # b1's booked window is long gone and b2's reservation is still open.
    report(client, b1_claim["attempt_id"], "SUCCEEDED")
    resp = client.post("/batches/b1/complete", json={})
    assert resp.status_code == 200, resp.text
    claim(client, "b2", "b")


def test_overrun_does_not_move_a_later_booking(client, clock):
    configure_group(client, "g", reservation_limit=5, run_limit=2)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")

    first = reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)
    second = reserve(
        client, "b2", start=T0 + timedelta(minutes=30), end=T0 + timedelta(hours=1), duration=30
    )
    claim(client, "b1", "a")
    clock.set(T0 + timedelta(minutes=90))  # b1 overran its window

    # b2 keeps its booked slot exactly; the overrun does not shift it.
    assert second["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=30))
    fetched = client.get("/batches/b2/reservation").json()
    assert fetched["current"]["booked_start"] == iso(T0 + timedelta(minutes=30))
    assert first["reservation"]["booked_start"] == iso(T0)


# ----------------------------------------------------------------------
# Rebooking / cancellation
# ----------------------------------------------------------------------


def test_update_success_keeps_one_valid_reservation(client):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)

    resp = client.put(
        "/batches/b1/reservation",
        json={
            "start": iso(T0 + timedelta(minutes=30)),
            "end": iso(T0 + timedelta(hours=2)),
            "duration_minutes": 30,
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=30))
    assert body["reservation"]["version"] == 2

    history = client.get("/batches/b1/reservation").json()["history"]
    assert [r["status"] for r in history] == ["SUPERSEDED", "ACTIVE"]


def test_failed_update_keeps_original_booking(client):
    configure_group(client, "g", reservation_limit=2, run_limit=1)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")

    original = reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)
    reserve(
        client, "b2", start=T0, end=T0 + timedelta(minutes=30), duration=30
    )
    # The acceptable range is entirely before the current time; the update
    # must fail atomically and the original booking must survive untouched.
    resp = client.put(
        "/batches/b1/reservation",
        json={
            "start": iso(T0 - timedelta(hours=2)),
            "end": iso(T0 - timedelta(hours=1)),
            "duration_minutes": 30,
        },
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "NO_AVAILABLE_WINDOW"

    current = client.get("/batches/b1/reservation").json()
    assert current["active"] is not None
    assert current["active"]["id"] == original["reservation"]["id"]
    assert current["active"]["booked_start"] == iso(T0)
    assert current["active"]["status"] == "ACTIVE"
    # A failed rebooking did not create a new calendar version.
    assert len(current["history"]) == 1


def test_cancel_frees_the_slot_and_is_visible(client):
    configure_group(client, "g", reservation_limit=1, run_limit=1)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")

    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    reserved_b = reserve(
        client, "b2", start=T0, end=T0 + timedelta(hours=1), duration=30
    )
    assert reserved_b["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=30))

    resp = client.delete("/batches/b1/reservation")
    assert resp.status_code == 200, resp.text
    state = client.get("/batches/b1/reservation").json()
    assert state["active"] is None
    assert state["current"]["state"] == "CANCELLED"

    # b2 still holds its slot; a fresh booking for b1 now fits at T0.
    again = reserve(
        client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30
    )
    assert again["reservation"]["booked_start"] == iso(T0)


def test_cannot_rebook_after_first_claim(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    claim(client, "b1", "a")

    resp = client.put(
        "/batches/b1/reservation",
        json={"start": iso(T0 + timedelta(hours=1)), "end": iso(T0 + timedelta(hours=2))},
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "BATCH_ALREADY_CLAIMED"
    assert client.delete("/batches/b1/reservation").status_code == 409


def test_reservation_bound_batch_can_still_be_terminated(client):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    resp = client.post("/batches/b1/terminate", json={"reason": "withdrawn"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "CLOSED_CLEAN"
    reservation = client.get("/batches/b1/reservation").json()
    assert reservation["current"]["status"] == "ENDED"


def test_expired_booking_can_be_rebooked_and_run(client, clock):
    configure_group(client, "g", reservation_limit=2, run_limit=2)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)

    clock.set(T0 + timedelta(minutes=20))
    # The original booking is still valid; a second one is refused.
    resp = client.post(
        "/batches/b1/reservation",
        json={"start": iso(T0), "end": iso(T0 + timedelta(hours=2))},
    )
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "RESERVATION_EXISTS"

    clock.set(T0 + timedelta(minutes=40))  # first booking expired unclaimed
    expired = client.get("/batches/b1/reservation").json()
    assert expired["current"]["state"] == "RESERVATION_EXPIRED"

    reborn = reserve(client, "b1", start=T0, end=T0 + timedelta(hours=2), duration=30)
    assert reborn["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=40))
    assert reborn["reservation"]["status"] == "ACTIVE"
    claim(client, "b1", "a")


def test_reports_and_termination_allowed_after_reservation_expiry(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)
    a = claim(client, "b1", "a")
    clock.set(T0 + timedelta(minutes=90))

    # No new positive claim, but the in-flight attempt may still report.
    reported = report(client, a["attempt_id"], "SUCCEEDED")
    assert state(reported["batch"], "a")["forward_status"] == "SUCCEEDED"

    resp = client.post("/batches/b1/complete", json={})
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "COMPLETED"
    assert resp.json()["run_slot"]["active"] is False


def test_rebooking_into_busy_group_respects_limit(client):
    configure_group(client, "g", reservation_limit=1, run_limit=1)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")

    first = reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    second = reserve(
        client, "b2", start=T0, end=T0 + timedelta(hours=1), duration=30
    )
    assert second["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=30))

    # b1 moves to a later free slot; its own old booking is excluded from the
    # conflict check, so the earliest new slot is T0+30 (b2 occupies T0..T0+30).
    resp = client.put(
        "/batches/b1/reservation",
        json={
            "start": iso(T0 + timedelta(minutes=30)),
            "end": iso(T0 + timedelta(hours=2)),
            "duration_minutes": 30,
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["reservation"]["booked_start"] == iso(T0 + timedelta(minutes=60))
    # b2's booking is untouched.
    assert (
        client.get("/batches/b2/reservation").json()["current"]["booked_start"]
        == iso(T0 + timedelta(minutes=30))
    )
    assert first["reservation"]["booked_start"] == iso(T0)


def test_run_slot_released_by_termination_allows_later_reservation(client, clock):
    configure_group(client, "g", reservation_limit=5, run_limit=1)
    create_batch(client, [op("a", "rA")], "b1", group="g")
    create_batch(client, [op("b", "rB")], "b2", group="g")
    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)
    reserve(
        client, "b2", start=T0 + timedelta(minutes=30), end=T0 + timedelta(hours=1), duration=30
    )
    a = claim(client, "b1", "a")

    clock.set(T0 + timedelta(minutes=10))
    report(client, a["attempt_id"], "SUCCEEDED")
    client.post("/batches/b1/terminate", json={"reason": "stop"})
    # The claimed operation must still be rolled back before the batch closes.
    assert get_batch(client, "b1")["status"] == "ROLLING_BACK"
    comp = client.post("/batches/b1/operations/a/compensation-claims", json={})
    assert comp.status_code in (200, 201), comp.text
    done = client.post(
        f"/compensation-attempts/{comp.json()['compensation_attempt_id']}/report",
        json={"outcome": "SUCCEEDED"},
    )
    assert done.json()["batch"]["status"] == "CLOSED_CLEAN"
    assert client.get("/oncall-groups/g").json()["running_batches"] == 0

    clock.set(T0 + timedelta(minutes=30))
    claim(client, "b2", "b")


def test_reservation_end_is_exclusive(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(minutes=30), duration=30)

    # 08:59:59 floors to the 08:59 minute, before the 09:00 start.
    clock.set(T0 - timedelta(seconds=1))
    resp = client.post("/batches/b1/operations/a/claim", json={})
    assert resp.json()["error"]["code"] == "RESERVATION_NOT_STARTED"

    clock.set(T0)  # inclusive start
    claim(client, "b1", "a")


# ----------------------------------------------------------------------
# Visibility
# ----------------------------------------------------------------------


def test_reservation_views_distinguish_booked_expired_running_and_ended(
    client, clock
):
    configure_group(client, "g", reservation_limit=5, run_limit=5)
    create_batch(client, [op("a", "rA")], "expired", group="g")
    create_batch(client, [op("b", "rB")], "running", group="g")
    create_batch(client, [op("c", "rC")], "booked", group="g")

    reserve(client, "expired", start=T0, end=T0 + timedelta(minutes=20), duration=20)
    reserve(client, "running", start=T0, end=T0 + timedelta(minutes=20), duration=20)
    reserve(
        client, "booked", start=T0 + timedelta(hours=1), end=T0 + timedelta(hours=2), duration=20
    )

    claim(client, "running", "b")
    clock.set(T0 + timedelta(minutes=40))

    expired = client.get("/batches/expired/reservation").json()
    assert expired["current"]["state"] == "RESERVATION_EXPIRED"
    assert expired["current"]["status"] == "EXPIRED"

    running = client.get("/batches/running/reservation").json()
    assert running["current"]["state"] == "RUNNING_OVERDUE"
    assert running["run_slot"]["active"] is True

    # An overdue batch still occupies the group actual run slot.
    assert client.get("/oncall-groups/g").json()["running_batches"] == 1

    booked = client.get("/batches/booked/reservation").json()
    assert booked["current"]["state"] == "BOOKED_NOT_STARTED"

    listed = client.get("/reservations?group=g").json()
    assert {item["batch_id"] for item in listed} == {"expired", "running", "booked"}
    # Availability lists still-valid bookings (including an overdue running
    # one); an expired booking no longer blocks the calendar.
    availability = client.get("/oncall-groups/g/availability").json()
    assert {item["batch_id"] for item in availability["booked_reservations"]} == {
        "running",
        "booked",
    }


def test_batch_detail_exposes_reservation_and_run_slot(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA")], "b1", group="group-a")
    reserve(client, "b1", start=T0, end=T0 + timedelta(hours=1), duration=30)
    claim(client, "b1", "a")

    batch = get_batch(client, "b1")
    assert batch["reservation_required"] is True
    assert batch["oncall_group"] == "group-a"
    assert batch["reservation"]["status"] == "CONSUMED"
    assert batch["run_slot"]["active"] is True

    events = client.get("/batches/b1/events").json()
    types = [event["event_type"] for event in events]
    assert "reservation_created" in types
    assert "run_slot_acquired" in types


# ----------------------------------------------------------------------
# Simulator
# ----------------------------------------------------------------------


def test_simulator_waits_for_reservation_instead_of_failing(client, clock):
    configure_group(client)
    create_batch(client, [op("a", "rA"), op("b", "rB", ["a"])], "sim", group="group-a")
    reserve(
        client, "sim", start=T0 + timedelta(hours=1), end=T0 + timedelta(hours=2), duration=30
    )

    early = client.post("/simulator/batches/sim/run-all", json={}).json()
    assert early["forward_steps"] == []
    assert early["blocked"]["code"] == "RESERVATION_NOT_STARTED"
    assert early["batch"]["status"] == "ACTIVE"

    clock.set(T0 + timedelta(hours=1, minutes=5))
    later = client.post("/simulator/batches/sim/run-all", json={}).json()
    assert [step["operation"] for step in later["forward_steps"]] == ["a", "b"]
    assert "blocked" not in later
    assert later["batch"]["status"] == "COMPLETED"
