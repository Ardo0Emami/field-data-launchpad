from datetime import UTC, datetime

import pytest

from launchpad.clock import DemoClock, FrozenClock, SystemClock
from launchpad.faults import NoFaults, ScriptedFaults
from launchpad.settings import ModeGuardError, Settings, require_mode, validate_mode_guards
from launchpad.wiring import build_clock, build_faults


@pytest.mark.parametrize(
    "env",
    [
        {"LAUNCHPAD_FAULTS": "x.yaml"},
        {"SOME_KEY": "fixture-abc"},
        {"LP_S3_ENDPOINT_URL": "http://localhost:9000"},
        {"LAUNCHPAD_CLOCK": "frozen"},
        {"LAUNCHPAD_CLOCK": "demo"},
    ],
)
def test_prod_refusals(env: dict[str, str]) -> None:
    with pytest.raises(ModeGuardError):
        validate_mode_guards(env, "prod")


def test_prod_allowed() -> None:
    validate_mode_guards({"AWS_ACCESS_KEY_ID": "AKIAREAL", "LAUNCHPAD_CLOCK": "system"}, "prod")


@pytest.mark.parametrize("mode", ["demo", "test"])
@pytest.mark.parametrize("var", ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"])
def test_demo_test_aws_guard(mode: str, var: str) -> None:
    with pytest.raises(ModeGuardError):
        validate_mode_guards({var: "real"}, mode)  # type: ignore[arg-type]
    validate_mode_guards({var: "fixture-x"}, mode)  # type: ignore[arg-type]
    validate_mode_guards({}, mode)  # type: ignore[arg-type]


def test_settings_from_env() -> None:
    assert Settings.from_env({"LAUNCHPAD_MODE": "test"}).mode == "test"
    for env in ({}, {"LAUNCHPAD_MODE": "dev"}):
        with pytest.raises(ModeGuardError):
            Settings.from_env(env)


def test_require_mode() -> None:
    require_mode(Settings("demo"), "demo", "test", command="demo clock")
    with pytest.raises(ModeGuardError, match="demo clock"):
        require_mode(Settings("prod"), "demo", "test", command="demo clock")


def test_build_clock() -> None:
    now = datetime(2026, 11, 9, tzinfo=UTC)
    assert isinstance(build_clock(Settings("prod")), SystemClock)
    assert isinstance(build_clock(Settings("demo"), lambda: now), DemoClock)
    with pytest.raises(ValueError):
        build_clock(Settings("demo"))
    fc = FrozenClock(now)
    assert build_clock(Settings("test"), frozen=fc) is fc


def test_build_faults(tmp_path: object) -> None:
    env = {"LAUNCHPAD_FAULTS": "f.yaml"}
    assert isinstance(build_faults(Settings("demo"), env), NoFaults)
    assert isinstance(build_faults(Settings("prod"), env), NoFaults)
    assert isinstance(build_faults(Settings("test"), {}), NoFaults)
    import pathlib

    p = pathlib.Path(str(tmp_path)) / "f.yaml"
    p.write_text("[]")
    assert isinstance(build_faults(Settings("test"), {"LAUNCHPAD_FAULTS": str(p)}), ScriptedFaults)
