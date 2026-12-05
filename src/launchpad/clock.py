import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta


def _utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("naive datetime rejected; pass a tz-aware datetime")
    return dt.astimezone(UTC)


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class FrozenClock:
    def __init__(self, now: datetime) -> None:
        self._now = _utc(now)

    def now(self) -> datetime:
        return self._now

    def advance(self, delta: timedelta) -> None:
        self._now += delta

    def set(self, dt: datetime) -> None:
        self._now = _utc(dt)


class DemoClock:
    def __init__(self, reader: Callable[[], datetime]) -> None:
        self._reader = reader

    def now(self) -> datetime:
        return _utc(self._reader())


class RealSleeper:
    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


class FakeSleeper:
    def __init__(self, clock: FrozenClock | None = None) -> None:
        self.sleeps: list[float] = []
        self._clock = clock

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self._clock is not None:
            self._clock.advance(timedelta(seconds=seconds))
