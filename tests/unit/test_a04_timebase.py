from datetime import UTC, date, datetime, timedelta

import pytest

from launchpad.timebase import (
    AmbiguousLocalTime,
    NonexistentLocalTime,
    aggregate_time,
    at_local,
    closed_weeks_desc,
    cutoff,
    due,
    in_week,
    lateness,
    week_bounds,
)

TORONTO = "America/Toronto"
VANCOUVER = "America/Vancouver"


def z(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


# tz, week_start, start, end, hours, cutoff, due
ROWS = [
    (
        TORONTO,
        "2026-03-02",
        "2026-03-02T05:00:00Z",
        "2026-03-09T04:00:00Z",
        167,
        "2026-03-11T10:00:00Z",
        "2026-03-11T13:00:00Z",
    ),
    (
        TORONTO,
        "2026-10-26",
        "2026-10-26T04:00:00Z",
        "2026-11-02T05:00:00Z",
        169,
        "2026-11-04T11:00:00Z",
        "2026-11-04T14:00:00Z",
    ),
    (
        TORONTO,
        "2026-11-09",
        "2026-11-09T05:00:00Z",
        "2026-11-16T05:00:00Z",
        168,
        "2026-11-18T11:00:00Z",
        "2026-11-18T14:00:00Z",
    ),
    (
        VANCOUVER,
        "2026-03-02",
        "2026-03-02T08:00:00Z",
        "2026-03-09T07:00:00Z",
        167,
        "2026-03-11T13:00:00Z",
        "2026-03-11T16:00:00Z",
    ),
    (
        VANCOUVER,  # tzdata 2026.6: British Columbia keeps UTC-7 after 2026-03-08, no fall-back
        "2026-10-26",
        "2026-10-26T07:00:00Z",
        "2026-11-02T07:00:00Z",
        168,
        "2026-11-04T13:00:00Z",
        "2026-11-04T16:00:00Z",
    ),
    (
        VANCOUVER,
        "2026-11-09",
        "2026-11-09T07:00:00Z",
        "2026-11-16T07:00:00Z",
        168,
        "2026-11-18T13:00:00Z",
        "2026-11-18T16:00:00Z",
    ),
    (
        TORONTO,
        "2026-11-16",
        "2026-11-16T05:00:00Z",
        "2026-11-23T05:00:00Z",
        168,
        "2026-11-25T11:00:00Z",
        "2026-11-25T14:00:00Z",
    ),
]


@pytest.mark.parametrize(("tz", "ws", "start", "end", "hours", "cut", "due_s"), ROWS)
def test_a04_instants_table(tz: str, ws: str, start: str, end: str, hours: int, cut: str, due_s: str) -> None:
    w = date.fromisoformat(ws)
    s, e = week_bounds(tz, w)
    assert (s, e) == (z(start), z(end))
    assert e - s == timedelta(hours=hours)
    assert cutoff(tz, w) == z(cut)
    assert due(tz, w) == z(due_s)


@pytest.mark.parametrize(("tz", "hours"), [(TORONTO, 167), (VANCOUVER, 168)])
def test_a04_spring_2027_week_length(tz: str, hours: int) -> None:
    s, e = week_bounds(tz, date(2027, 3, 8))
    assert e - s == timedelta(hours=hours)


def test_a04_half_open_edges() -> None:
    s, e = week_bounds(TORONTO, date(2026, 11, 9))
    assert in_week(s, s, e)
    assert not in_week(e, s, e)
    assert in_week(e - timedelta(microseconds=1), s, e)
    assert not in_week(s - timedelta(microseconds=1), s, e)


def test_a04_aggregate_time() -> None:
    assert aggregate_time(z("2026-11-16T05:00:00Z")) == datetime(2026, 11, 16, 4, 59, 59, 999999, tzinfo=UTC)


def test_a04_at_local_gap_and_fold() -> None:
    with pytest.raises(NonexistentLocalTime):
        at_local(TORONTO, date(2026, 3, 8), "02:30")
    with pytest.raises(AmbiguousLocalTime):
        at_local(TORONTO, date(2026, 11, 1), "01:30")
    assert at_local(TORONTO, date(2026, 11, 1), "00:30") == z("2026-11-01T04:30:00Z")


def test_a04_lateness_clamps_at_zero() -> None:
    d = z("2026-11-18T14:00:00Z")
    assert lateness(z("2026-11-18T13:00:00Z"), d) == timedelta(0)
    assert lateness(d, d) == timedelta(0)
    assert lateness(z("2026-11-18T15:30:00Z"), d) == timedelta(hours=1, minutes=30)


def test_a04_closed_weeks_desc_cutoff_inclusive() -> None:
    first = date(2026, 11, 2)
    cut_w1 = z("2026-11-18T11:00:00Z")  # alder 2026-11-09 cutoff
    just_before = cut_w1 - timedelta(microseconds=1)
    assert closed_weeks_desc(TORONTO, first, just_before, "06:00") == [date(2026, 11, 2)]
    assert closed_weeks_desc(TORONTO, first, cut_w1, "06:00") == [date(2026, 11, 9), date(2026, 11, 2)]
    assert closed_weeks_desc(TORONTO, first, z("2026-11-01T00:00:00Z"), "06:00") == []


def test_a04_rejects_naive_and_non_monday() -> None:
    naive = datetime(2026, 11, 18, 14, 0)
    aware = z("2026-11-18T14:00:00Z")
    with pytest.raises(ValueError, match="naive"):
        lateness(naive, aware)
    with pytest.raises(ValueError, match="naive"):
        aggregate_time(naive)
    with pytest.raises(ValueError, match="naive"):
        in_week(naive, aware, aware)
    with pytest.raises(ValueError, match="naive"):
        closed_weeks_desc(TORONTO, date(2026, 11, 2), naive, "06:00")
    with pytest.raises(ValueError, match="Monday"):
        week_bounds(TORONTO, date(2026, 11, 10))
