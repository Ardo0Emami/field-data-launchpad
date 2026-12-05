from datetime import UTC, datetime, timedelta, timezone

import pytest

from launchpad.clock import DemoClock, FakeSleeper, FrozenClock, SystemClock

T0 = datetime(2026, 11, 9, 12, 0, tzinfo=UTC)


def test_system_clock_utc() -> None:
    assert SystemClock().now().utcoffset() == timedelta(0)


def test_frozen_advance_set_and_tz_normalised() -> None:
    c = FrozenClock(datetime(2026, 11, 9, 14, 0, tzinfo=timezone(timedelta(hours=2))))
    assert c.now() == T0 and c.now().tzinfo is UTC
    c.advance(timedelta(minutes=5))
    assert c.now() == T0 + timedelta(minutes=5)
    c.set(T0)
    assert c.now() == T0


def test_naive_rejected() -> None:
    with pytest.raises(ValueError):
        FrozenClock(datetime(2026, 1, 1))
    with pytest.raises(ValueError):
        FrozenClock(T0).set(datetime(2026, 1, 1))
    with pytest.raises(ValueError):
        DemoClock(lambda: datetime(2026, 1, 1)).now()


def test_demo_clock_reads() -> None:
    assert DemoClock(lambda: T0).now() == T0


def test_fake_sleeper_records_and_advances() -> None:
    c = FrozenClock(T0)
    s = FakeSleeper(c)
    s.sleep(1.5)
    s.sleep(2)
    assert s.sleeps == [1.5, 2]
    assert c.now() == T0 + timedelta(seconds=3.5)
    FakeSleeper().sleep(1)
