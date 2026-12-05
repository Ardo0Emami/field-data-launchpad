"""Business clock: tenant-local weeks and deadlines as UTC instants (half-open intervals)."""

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

_US = timedelta(microseconds=1)


class NonexistentLocalTime(ValueError):  # noqa: N818
    """The local wall time falls in a DST gap."""


class AmbiguousLocalTime(ValueError):  # noqa: N818
    """The local wall time occurs twice (DST fold)."""


def _utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("naive datetime not allowed")
    return ts.astimezone(UTC)


def at_local(tz: str, d: date, hhmm: str) -> datetime:
    zone = ZoneInfo(tz)
    h, m = hhmm.split(":")
    naive = datetime.combine(d, time(int(h), int(m)))
    first = naive.replace(tzinfo=zone, fold=0)
    second = naive.replace(tzinfo=zone, fold=1)
    if first.astimezone(UTC).astimezone(zone).replace(tzinfo=None) != naive:
        raise NonexistentLocalTime(f"{naive} does not exist in {tz}")
    if first.utcoffset() != second.utcoffset():
        raise AmbiguousLocalTime(f"{naive} is ambiguous in {tz}")
    return first.astimezone(UTC)


def week_bounds(tz: str, week_start: date) -> tuple[datetime, datetime]:
    if week_start.weekday() != 0:
        raise ValueError(f"week_start {week_start} is not a Monday")
    # End is the next local Monday converted to UTC, never start + 7*24h.
    return at_local(tz, week_start, "00:00"), at_local(tz, week_start + timedelta(days=7), "00:00")


def cutoff(tz: str, week_start: date, cutoff_local: str = "06:00") -> datetime:
    return at_local(tz, week_start + timedelta(days=9), cutoff_local)


def due(tz: str, week_start: date, due_local: str = "09:00") -> datetime:
    return at_local(tz, week_start + timedelta(days=9), due_local)


def aggregate_time(week_end_utc: datetime) -> datetime:
    return _utc(week_end_utc) - _US


def lateness(published_at: datetime, due_utc: datetime) -> timedelta:
    return max(timedelta(0), _utc(published_at) - _utc(due_utc))


def in_week(ts: datetime, start: datetime, end: datetime) -> bool:
    return _utc(start) <= _utc(ts) < _utc(end)


def closed_weeks_desc(tz: str, first_week_start: date, now_utc: datetime, cutoff_local: str) -> list[date]:
    now = _utc(now_utc)
    if first_week_start.weekday() != 0:
        raise ValueError(f"first_week_start {first_week_start} is not a Monday")
    weeks: list[date] = []
    w = first_week_start
    while cutoff(tz, w, cutoff_local) <= now:
        weeks.append(w)
        w += timedelta(days=7)
    return weeks[::-1]
