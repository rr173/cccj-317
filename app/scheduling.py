"""UTC-minute time parsing and earliest-slot search for release reservations.

All reservation arithmetic in this service uses integers representing Unix
minutes.  An interval ``[start, end)`` covers the whole minutes
``start, start + 1, ..., end - 1``; the start minute is included and the end
minute is not.
"""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from typing import Any, Iterable, Optional, Sequence

MINUTE = 60
ISO_DURATION_RE = re.compile(
    r"^\s*P(?:(?P<days>\d+(?:\.\d+)?)D)?"
    r"(?:T(?:(?P<hours>\d+(?:\.\d+)?)H)?(?:(?P<minutes>\d+(?:\.\d+)?)M)?"
    r"(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?\s*$",
    re.IGNORECASE,
)
CLOCK_DURATION_RE = re.compile(
    r"^\s*(?:(?P<hours>\d+):)?(?P<minutes>\d+)(?::(?P<seconds>\d+))?\s*$"
)
SHORT_DURATION_RE = re.compile(
    r"^\s*(?:(?P<hours>\d+(?:\.\d+)?)h)?\s*(?:(?P<minutes>\d+(?:\.\d+)?)m)?"
    r"\s*(?:(?P<seconds>\d+(?:\.\d+)?)s)?\s*$",
    re.IGNORECASE,
)


class TimeParseError(ValueError):
    pass


def utc_minute(value: Any, field: str = "time") -> int:
    """Parse an ISO-8601/epoch timestamp and floor it to a UTC whole minute."""

    if isinstance(value, bool):
        raise TimeParseError(f"{field} must be a UTC timestamp, not a boolean.")
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(float(value), timezone.utc)
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise TimeParseError(f"{field} must not be empty.")
        # A bare number is accepted as Unix seconds, which is handy for tests
        # and for clients that already store epoch values.
        try:
            if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", raw):
                dt = datetime.fromtimestamp(float(raw), timezone.utc)
            else:
                text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
                dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise TimeParseError(
                f"{field} must be an ISO-8601 UTC timestamp or Unix seconds: {value!r}."
            ) from exc
    else:
        raise TimeParseError(f"{field} must be an ISO-8601 UTC timestamp or Unix seconds.")

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return math.floor(dt.timestamp() / MINUTE)


def minute_iso(minute: int) -> str:
    """Render an integer Unix minute as canonical UTC ISO-8601."""

    return datetime.fromtimestamp(minute * MINUTE, timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def now_minute(clock_value: datetime) -> int:
    dt = clock_value
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return math.floor(dt.astimezone(timezone.utc).timestamp() / MINUTE)


def duration_minutes(value: Any, field: str = "duration") -> int:
    """Parse a duration into a positive number of whole minutes.

    Numeric values are interpreted as minutes by default.  Strings accept
    ISO-8601 durations (``PT90M``), ``HH:MM[:SS]`` and compact ``1h30m`` forms.
    Fractions are rounded up so the booked slot is never shorter than asked.
    """

    if value is None:
        raise TimeParseError(f"{field} is required.")
    if isinstance(value, bool):
        raise TimeParseError(f"{field} must be a positive duration.")

    minutes: Optional[float] = None
    if isinstance(value, (int, float)):
        minutes = float(value)
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise TimeParseError(f"{field} must not be empty.")
        try:
            if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", raw):
                minutes = float(raw)
            else:
                match = ISO_DURATION_RE.fullmatch(raw)
                if match and any(match.groupdict().values()):
                    minutes = (
                        float(match.group("days") or 0) * 24 * 60
                        + float(match.group("hours") or 0) * 60
                        + float(match.group("minutes") or 0)
                        + float(match.group("seconds") or 0) / 60
                    )
                else:
                    match = CLOCK_DURATION_RE.fullmatch(raw)
                    if match and (match.group("hours") is not None or ":" in raw):
                        minutes = (
                            float(match.group("hours") or 0) * 60
                            + float(match.group("minutes") or 0)
                            + float(match.group("seconds") or 0) / 60
                        )
                    else:
                        match = SHORT_DURATION_RE.fullmatch(raw)
                        if match and any(match.groupdict().values()):
                            minutes = (
                                float(match.group("hours") or 0) * 60
                                + float(match.group("minutes") or 0)
                                + float(match.group("seconds") or 0) / 60
                            )
        except ValueError as exc:
            raise TimeParseError(f"Invalid {field}: {value!r}.") from exc
    else:
        raise TimeParseError(f"{field} must be a duration.")

    if minutes is None:
        raise TimeParseError(f"Invalid {field}: {value!r}.")
    if not math.isfinite(minutes) or minutes <= 0:
        raise TimeParseError(f"{field} must be greater than zero.")
    return max(1, math.ceil(minutes))


def duration_seconds(value: Any, field: str = "duration_seconds") -> int:
    """Convert a positive seconds duration to whole minutes (rounded up)."""

    if isinstance(value, bool):
        raise TimeParseError(f"{field} must be a positive duration.")
    try:
        seconds = float(value)
    except (TypeError, ValueError) as exc:
        raise TimeParseError(f"Invalid {field}: {value!r}.") from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise TimeParseError(f"{field} must be greater than zero.")
    return max(1, math.ceil(seconds / MINUTE))


def intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start < b_end and b_start < a_end


def find_earliest_slot(
    *,
    earliest: int,
    request_start: int,
    request_end: int,
    duration: int,
    windows: Sequence[tuple[int, int]],
    resource_intervals: Iterable[tuple[int, int]],
    group_intervals: Iterable[tuple[int, int]],
    group_limit: int,
) -> Optional[int]:
    """Find the earliest feasible start minute.

    The returned interval must:
      * begin at or after ``max(earliest, request_start)``;
      * end at or before ``request_end``;
      * be wholly contained in one configured duty window;
      * not overlap any reserved resource interval; and
      * not make the group's active-reservation count exceed ``group_limit``
        in any minute.
    """

    hard_start = max(earliest, request_start)
    if duration <= 0 or group_limit <= 0 or request_end - hard_start < duration:
        return None

    resource_intervals = sorted(set(resource_intervals))
    group_intervals = sorted(set(group_intervals))

    for window_start, window_end in sorted(set(windows)):
        segment_start = max(hard_start, window_start)
        last_start = min(request_end, window_end) - duration
        if last_start < segment_start:
            continue

        candidate = segment_start
        while candidate <= last_start:
            blocked_until: Optional[int] = None
            candidate_end = candidate + duration
            for reserved_start, reserved_end in resource_intervals:
                if reserved_start < candidate_end and reserved_end > candidate:
                    if blocked_until is None or reserved_end > blocked_until:
                        blocked_until = reserved_end

            if blocked_until is not None:
                candidate = max(candidate + 1, blocked_until)
                continue

            violation: Optional[int] = None
            for minute in range(candidate, candidate_end):
                in_use = sum(
                    1
                    for reserved_start, reserved_end in group_intervals
                    if reserved_start <= minute < reserved_end
                )
                if in_use >= group_limit:
                    violation = minute
                    break

            if violation is None:
                return candidate

            # Every start in [candidate, full_block_end) includes a minute at
            # which the group is already at its reservation limit.  Jump over
            # the whole consecutive full block.
            full_block_end = violation
            while full_block_end < candidate_end and sum(
                1
                for reserved_start, reserved_end in group_intervals
                if reserved_start <= full_block_end < reserved_end
            ) >= group_limit:
                full_block_end += 1
            candidate = max(candidate + 1, full_block_end)

    return None
